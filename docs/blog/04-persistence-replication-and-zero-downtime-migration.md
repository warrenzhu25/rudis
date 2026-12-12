> **Language:** **English** | [中文](zh-CN/04-persistence-replication-and-zero-downtime-migration.md)

# Part 4: Forkless Persistence, Dual-Channel Replication, and Zero-Downtime Migration

*Part 4 of [How Rudis Works Internally](README.md).*

For fifteen years, Redis's secret weapon for persistence and replication has been a single Unix system call: `fork()`. Whenever Redis needs to write a point-in-time **RDB** (Redis Database binary snapshot) file (`BGSAVE`), compact its **AOF** (Append-Only File, a write-ahead log of every mutating command), or stream a full copy of the database to a brand-new replica, it calls `fork()`. The Linux virtual-memory subsystem freezes a point-in-time view of the heap via **copy-on-write (CoW)** page tables—meaning parent and child share the same RAM pages until a write forces the kernel to copy a modified page—and the child process streams that snapshot to disk or over the network while the parent keeps serving clients.

On a single-threaded C process, `fork()` is an extraordinarily clever trick. On a multi-threaded **`io_uring`** (Linux's asynchronous I/O ring interface) engine, however, `fork()` is a non-starter: live `io_uring` submission/completion rings and 16 running worker threads cannot safely cross `fork()`. Even in single-threaded Redis and Valkey, `fork()` carries a hidden tax that production operators eventually hit under peak load: page-table duplication stalls and 4 KiB CoW memory spikes that can double **RSS** (Resident Set Size, the process's physical RAM usage) and shatter tail latency.

This fourth part of the series walks through Rudis's forkless persistence and replication stack from first principles to production benchmarks:

1. **Background:** Why `fork()` page-level CoW hurts under write load and how **`PSYNC2`** (Redis's partial/full replication sync protocol) works on the wire.
2. **Architecture:** Key-level userspace CoW (`AofImage`), dual-channel replication, zero-disk streaming RDB demux, and shard-to-shard **`DFLY FLOW`** (Dragonfly's parallel per-shard replication protocol).
3. **Bottlenecks & Optimizations:** Cutting full sync by **3.14×** (`3.05 s` → `0.97 s`, `594 MB/s`) and accelerating **LZF** (the fast lossless compression Redis uses inside RDB files) decompression by >3×.
4. **Deep Engineering Lessons:** Why in-memory `Vec<u8>` lost to temp-file `mmap` (memory-mapped file I/O) by 35% until we switched to **`memfd_create`** (a Linux syscall for anonymous RAM-backed file descriptors), how shared `AofImage` `SELECTDB` framing broke Atomic Slot Migration, and how dual-channel replication eliminated 18× reconnect storms.
5. **Benchmarks:** Head-to-head numbers against Valkey 9.2.0 / 8.1.9 and Dragonfly v2.1 / v1.39, including **659 MB/s** live Valkey migration.

---

## 1. Background: Why `fork()` Hurts and How `PSYNC2` Works

### The Hidden Cost of `fork()` Page-Level CoW

Every Linux process owns a hierarchy of page tables mapping virtual addresses to physical 4 KiB DRAM frames. When a 64 GiB Redis instance calls `fork()`, the kernel does not copy 64 GiB of data immediately; it duplicates the parent's page tables into the child and marks every writable page read-only in both processes. Two penalties follow immediately:

1. **The `fork()` stall itself:** A 64 GiB heap backed by 4 KiB pages requires ~16 million page-table entries (~128 MiB of page tables). Walking and duplicating them happens synchronously inside `fork()` while the event loop is frozen for tens or hundreds of milliseconds.
2. **256× memory amplification on writes:** Mutating an 8-byte counter or a 16-byte key triggers a hardware page fault because the MMU tracks permissions at **4 KiB granularity**. The kernel must allocate and copy an entire 4,096-byte page. Because hash table keys scatter randomly across the heap, mutating 5–10% of keys during a 5-second `BGSAVE` often dirties almost every page in the process—explaining why Redis runbooks advise keeping 50% of RAM free.

For a shared-nothing, thread-per-core engine like Rudis, POSIX `fork()` only clones the calling thread, leaving every other shard's allocator arenas and kernel `io_uring` rings unusable in the child. We needed an architecture that never calls `fork()`.

### How `PSYNC2` Works on the Wire

Rudis is 100% wire-compatible with Redis/Valkey `PSYNC2` in both directions. When a replica connects to a master, it sends `PSYNC <replid> <offset>`:

- **Partial resync (`+CONTINUE`):** The master maintains a fixed-size circular replication backlog tagged with monotonically increasing byte offsets. If the replica's `<offset>` still sits inside the backlog, the master streams only the missed bytes.
- **Full sync (`+FULLRESYNC <replid> <offset>`):** If the replica is brand new or fell behind the backlog, the master sends a complete point-in-time RDB snapshot followed immediately by every live write that arrived during the transfer. In **diskless replication**, the master streams the RDB directly onto TCP framed as `$EOF:<40-hex-mark>\r\n<rdb bytes><40-hex-mark>`, followed seamlessly by the live RESP stream.

---

## 2. Architecture: Forkless CoW, Dual-Channel Replication, and Zero-Disk Streaming

### Userspace Key-Level CoW (`AofImage`)

A point-in-time snapshot at logical time $T$ only needs to defend against one race: a live client overwriting or deleting a key *before* the background iterator visits it. Rudis solves this completely in userspace with `AofImage` (Rudis's userspace key-level snapshot iterator in `src/aof.rs` and `src/replication.rs`):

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

1. **Coordinated cut (`ReplicationHub::apply_token`):** A brief (<1 ms) synchronization barrier pauses cross-shard writes so all shards stamp the exact same snapshot epoch $T$. Cross-shard `MSET` and `MULTI/EXEC` land either wholly inside the snapshot or wholly after it in the replication/AOF stream.
2. **Incremental per-shard scan:** Each shard walks its own `RawSegment`s (fixed-size contiguous chunks of its hash table) in small cooperative slices interleaved with client requests, emitting ~2 MiB standard RDB v11 chunks with zero inter-core locks.
3. **Key-level pre-image hook:** If a live write mutates, expires, or deletes a key ahead of the cursor, the shard serializes its pre-mutation value first, marks it dumped for epoch $T$, and then applies the write.

The same `AofImage` iterator powers Rudis's **Multipart AOF** rewrites (`src/aof.rs`), generating a fresh base snapshot without `fork()` while live writes append to an incremental AOF part file.

### Dual-Channel Replication (`repl-rdb-channel yes`, Default ON)

In traditional single-connection `PSYNC2`, live writes arriving during a full sync cannot be transmitted until the entire RDB finishes transferring, so they accumulate in the master's per-replica output buffer (`client-output-buffer-limit replica`, the memory cap on queued writes before the master disconnects a lagging replica).

Rudis implements Valkey 8 / Redis 8-compatible **dual-channel replication** (enabled by default via `repl-rdb-channel yes`): the replica opens a second TCP connection dedicated solely to the bulk RDB stream, freeing the primary replication socket to drain live writes into the replica's buffer immediately as they happen.

### Zero-Disk Streaming RDB Demux & Parallel `DFLY FLOW`

Classic full-sync loading pays two stacked penalties: spooling the full RDB before parsing starts, and having every shard scan 100% of the RDB while skipping $(N-1)/N$ of the keys. Rudis eliminates both with two complementary paths (`src/redis_rdb.rs`, `src/replication.rs`):

```text
External Migration (Valkey / Redis -> Rudis via PSYNC2):
  TCP chunks -> StreamingRdbDemuxer (incremental CRC64, ZERO LZF decompression on Shard 0)
                  ├──► Shard 0: decompress LZF (SIMD memset/memcpy) + insert into staging ShardDb
                  ├──► Shard 1: decompress LZF + insert in parallel
                  └──► ... Shard N-1  ──► OP_EOF + CRC64 OK ──► atomic swap!

Internal Replication (Rudis <-> Rudis via DFLY FLOW, `CONFIG SET repl-parallel-flows yes`):
  Master Shard 0 ──TCP flow 0──► Replica Shard 0 (direct load into staging ShardDb, zero re-hash!)
  Master Shard 1 ──TCP flow 1──► Replica Shard 1 (direct load into staging ShardDb, zero re-hash!)
  ...
  Master Shard N-1 ─TCP flow N-1─► Replica Shard N-1 (100% parallel full sync + parallel live stream!)
```

- **External migration (`PSYNC2` + `StreamingRdbDemuxer`):** As TCP chunks arrive from Valkey or Redis, `StreamingRdbDemuxer` (Rudis's single-pass RDB stream router) parses key headers on the fly, computes incremental CRC64 checksums, and dispatches still-compressed payloads directly to owning shards—with zero LZF decompression on the demux thread. Each shard decompresses and inserts into a staging `ShardDb` (each core's private in-memory key-value store) in parallel, then performs an atomic swap on `OP_EOF`.
- **Rudis-to-Rudis (`DFLY FLOW`):** Each master shard streams directly to its peer replica shard over a dedicated TCP connection running on that shard's own `io_uring` reactor—eliminating re-hashing and parallelizing both full sync and live replication streams.

---

## 3. Bottlenecks & Optimizations

### Profiling Full Sync: Cutting Wall-Clock Time by 3.14× (`9825e1c`)

Our initial `PSYNC2` implementation passed Redis's replication TCL suites and bidirectional Valkey compatibility tests, but took **3.05 s** (`189 MB/s`) to sync **1M × 512 B** (`524 MB` RDB / `577 MB` RAM) between two 8-thread instances over loopback. Profiling both sides exposed three bottlenecks, each consuming roughly one-third of total time:

1. **Serial master serialization:** `stream_full_sync` requested a chunk from Shard 0, awaited TCP `write_all`, and only then polled Shard 1—leaving 7 cores idle and never overlapping CPU with socket I/O.
2. **524M `memcmp` calls on the replica:** Scanning for the unknown-length `$EOF:<40-hex-mark>` boundary via `buf.windows(40).position(|w| w == mark)` burned ~1.5 s of pure CPU.
3. **8× redundant CRC64 verification:** Every shard independently ran a full 524 MB CRC64 pass over the mapped RDB before loading its keys.

The three-part fix (`9825e1c`):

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

- **Parallel master shard serialization:** All $N$ shards serialize ~2 MiB chunks concurrently into a shared TCP writer. Each chunk is prefixed with a 2-byte RDB `SELECTDB` opcode (`0xFE <db>`, the RDB marker that tells the loader which logical database index the following keys belong to) so arbitrarily interleaved chunks remain 100% valid RDB v11 for Rudis, Redis, and Valkey alike.
- **SIMD EOF scanning with 39-byte carry:** Replaced `windows(40)` with `memchr::memmem::find` plus a 39-byte `carry` boundary buffer in `RdbSpool::feed_slice` (the replica's incoming RDB spooler) to catch 40-byte markers split across consecutive TCP reads with zero rescans.
- **Streaming CRC64 in the receive loop:** `RdbSpool` holds back the trailing 8 bytes in a sliding `tail: [u8; 8]` array and feeds every byte shifted out into `crc64_update`:

```rust
// Inside RdbSpool::finish() (src/replication.rs)
if bytes.len() >= 18
    && bytes.starts_with(b"REDIS")
    && crate::redis_rdb::header_version(&bytes).is_ok_and(|v| v >= 5)
    && self.tail_len == 8
{
    let expected = u64::from_le_bytes(self.tail);
    if expected == 0 || expected == self.crc {
        crc_verified = true; // All 8 shards skip redundant CRC64 during parallel load
    }
}
```

On **1M × 512 B**, full sync dropped from **3.05 s → 0.97 s** (**3.14×**, **594 MB/s**); on **2M × 64 B** (`153 MB` RDB / `246 MB` RAM), it dropped from **1.05 s → 0.47 s** (**2.25×**, **528 MB/s** / **4.29M keys/s**).

### Vectorized LZF Decompression

Replacing byte-by-byte `Vec::push` in the RDB LZF decoder with safe Rust SIMD primitives—`resize` (`memset` for `back == 1`), `extend_from_within` (`memcpy` for `back >= len`), and exponential doubling—cut RDB load CPU by **>3×** and reduced Adaptive LZF `GET` overhead to **+8%** while saving **−80.8% `used_memory`** and **−64.4% RSS** on JSON workloads.

---

## 4. Deep Engineering Lessons

### Lesson 1: Why In-Memory `Vec<u8>` Lost to Disk by 35% — And How `memfd_create` Won (`2e65902`)

When we implemented diskless loading (`repl-diskless-load=on-empty-db`), our intuition was obvious: spooling the incoming RDB into an in-memory `Vec<u8>` should beat writing a temporary file and `mmap`ing it. The 3-round A/B benchmark on `545 MiB` (`1M × 512 B`) proved the opposite:

| Diskless Load Spool Mode (`1M × 512 B`, `545 MiB` RAM) | Duration (s) | Throughput (MiB/s) | Disk Write (MB) | Gain |
| :--- | ---: | ---: | ---: | ---: |
| `disabled` (temp file + `mmap`) | 1.13 | 484 | 524 | Baseline |
| `on-empty-db` (`Vec<u8>`) | 1.52 | 360 | 0 | −35% |
| **`on-empty-db` (`memfd_create` + `mmap`)** | **1.25** | **437** | **0** | **+21% vs. `Vec`** |

Because diskless `$EOF:<mark>` streaming does not announce total RDB length up front, `Vec::with_capacity(1 MiB)` grew geometrically—doubling at 2, 4, 8, …, 512, and **1,024 MiB**. Every doubling forced jemalloc to allocate a brand-new huge contiguous extent and `memcpy` the entire buffer, moving **~1.5 GB of RAM** to receive a 524 MB stream. By contrast, `write()` to a temp file lands directly in the Linux page cache in 4 KiB increments with zero reallocations and maps in O(1) via `mmap()`.

The Linux-native fix (`2e65902`, `src/replication.rs`, `src/aof.rs`) is **`libc::memfd_create`** (a Linux system call that creates an anonymous, RAM-backed file descriptor with no path on disk):

1. `RdbSpool::in_memory` creates an anonymous RAM-backed file descriptor (`MFD_CLOEXEC`) with zero filesystem touch and zero disk I/O (works inside read-only containers).
2. Socket reads append via `file.write_all(slice)`, growing anonymous `shmem` pages in 4 KiB increments with zero geometric reallocations and zero `memcpy`.
3. `finish()` calls `mmap(PROT_READ, MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`, wraps the mapping in `Bytes::from_owner(map)`, and closes the fd. Once all shards drop their `Bytes` handle, `munmap` returns 100% of the memory straight to the kernel.

### Lesson 2: Multi-DB `SELECTDB` Framing & Shared `AofImage` Stream Corruption (`2249e22`)

Interleaving parallel shard RDB chunks requires every chunk to carry a 2-byte `SELECTDB` opcode (`0xFE <db>`) so multi-DB keys stay bound to the right logical database in both standard RDB loaders and `StreamingRdbDemuxer`.

The night we landed parallel shard full sync, CI immediately failed `unit/cluster/atomic-slot-migration`. Why? `AofImage` is shared across three subsystems: `BGSAVE` (binary RDB), replica full sync (binary RDB), and Atomic Slot Migration (`AofImage::start_migration`, which emits text RESP `RESTORE` commands). Injecting raw binary `0xFE 0x00` into ASM's text RESP stream instantly broke protocol framing on the destination node.

Guarding `SELECTDB` emission with `self.migration.is_none()` preserved multi-DB safety for binary RDB streams while keeping RESP migration streams clean—a sharp reminder that shared streaming iterators must make wire-format boundaries explicit in the type or state machine.

### Lesson 3: Single-Connection `PSYNC` Disconnect Storms Under 60 MB/s Write Load

Under a continuous **60 MB/s** write stream with a 32 MB `client-output-buffer-limit replica`, single-connection `PSYNC` entered a fatal loop: before the RDB finished transferring, buffered live writes overflowed the 32 MB cap, the master disconnected the replica to avoid OOM, and the replica immediately reconnected to restart full sync—repeating **13–18 times** without ever linking. With dual-channel replication (`repl-rdb-channel yes`), live writes drain immediately on the primary socket while the bulk RDB streams on the second socket, linking on the **first attempt in ~2.30 s** with zero disconnects.

---

## 5. Benchmarks & Trade-Offs

### Dual-Channel Full Sync Under Live Write Load (Valkey 9.2.0 & Dragonfly v2.1)

Measured on a **32-physical-core Linux VM** (`taskset` pinned: 6 CPUs master, 6 CPUs replica, 6 CPUs `memtier_benchmark`, `400K × 256 B` keys, continuous `SET` load during full sync; full report in [`docs/benchmarks/replication_dual_channel.md`](../benchmarks/replication_dual_channel.md)). **ΔPSS** (Proportional Set Size delta) measures the actual physical RAM added to the master during the sync:

| Engine / Mode | Full Sync (s) | Master ΔPSS (MB) | Repl Buffer (MB) | Write (ops/s) | P99 (ms) | Sync Gain vs. Valkey |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rudis 0.1.0 (dual-channel ON, default)** | **0.535** | 45.3 | **4.45** | **845K** | 0.99 | **13.1×** |
| **Rudis 0.1.0 (dual-channel OFF)** | **0.254** | 68.8 | 14.1 | 795K | 1.10 | **27.5×** |
| **Valkey 9.2.0** | 6.99 | 261 | 215 | 556K | 1.03 | 1.00× |
| **Dragonfly v2.1** | 0.618 | **23.9** | N/A\* | 703K | **0.82** | 11.3× |

> \* Dragonfly does not populate Redis's `mem_total_replication_buffers` field; its master physical memory growth is captured directly via `/proc/<pid>/smaps_rollup` (`23.9 MB`).

- **Dual-channel ON vs. OFF:** Cuts master peak replication buffer by **−68.4%** (`14.1 MB` → `4.45 MB`), cuts master peak ΔPSS by **−34.1%** (`68.8 MB` → `45.3 MB`), lifts foreground write throughput by **+6.2%**, and lowers p99 by **−10.2%**.
- **vs. Valkey 9.2.0:** **13.1×** faster full sync, **48.3×** smaller replication buffer (Valkey nearly hit its 256 MB hard disconnect limit), **5.75×** lower master peak ΔPSS, and **+52.0%** higher foreground write throughput.
- **vs. Dragonfly v2.1:** **13.5%** faster full sync and **+20.2%** higher foreground write throughput; Dragonfly achieves lower master ΔPSS (`23.9 MB` vs. `45.3 MB`) via per-shard `DFLY FLOW` streams.
- **Honest trade-off:** On small datasets (~100 MB), single-channel finishes faster (`254 ms` vs. `535 ms`) because it uses incremental streaming demux, whereas dual-channel spools into `memfd_create` before parallel shard load. On multi-GB datasets under heavy writes, dual-channel prevents `client-output-buffer-limit` disconnect storms.

### Forkless `BGSAVE` & Cold Load Under Active Writes (Historical: Valkey 8.1.9 & Dragonfly v1.39)

Measured on **1M × 1 KB** incompressible random keys (~1 GB on real NVMe, 8 physical cores; full report in [`docs/benchmarks/rdb_snapshot.md`](../benchmarks/rdb_snapshot.md)):

| Engine (8 Cores) | Idle Save (s) | Save BW (MB/s) | Active `SET` (ops/s) | Retention (%) | P99 (ms) | P99.9 (ms) | CoW +PSS (MB) | Cold Load (s) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rudis 0.1.0 (RDB)** | **1.97** | 504 | **1.31M** | **90.5** | **1.01** | **2.72** | **52.5** | **1.04** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 | 126 | 194K | 45.4 | 7.78 | 16.9 | 224 | 2.97 |
| **Valkey 8.1.9 (8×1 Multi-Proc)** | 1.25 | 792 | 1.64M | 87.0 | 0.75 | 3.71 | 941 | 0.40 |
| **Dragonfly v1.39 (RDB)** | 17.4 | 57.1 | 728K | 80.2 | 1.18 | 4.00 | 729 | 2.78 |
| **Dragonfly v1.39 (Native DFS)** | 4.52 | 197 | 624K | 72.0 | 1.65 | 5.38 | 29.0 | 0.38 |

Valkey 8×1 multi-process achieves fast idle save (`1.25 s`) and cold load (`0.40 s`), but when active writes run during `BGSAVE`, all 8 processes `fork()` simultaneously and spike memory by **+941 MB** (`+70.6%`, nearly 2× RAM). Rudis keeps a single endpoint and standard `dump.rdb`, retains **90.5%** write throughput, and holds CoW overhead to **+52.5 MB** (`+4.8%` — **17.9×** smaller than Valkey 8×1 and **13.9×** smaller than Dragonfly RDB's `+729 MB` / `+67.0%`).

### Zero-Downtime Valkey Migration & Parallel `DFLY FLOW` (8 Cores)

| Scenario (8 Threads) | Baseline (s) | Baseline BW (MB/s\*) | Optimized (s) | Optimized BW (MB/s\*) | Gain |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Valkey → Rudis live migration** (`201K` keys, `133 MB`) | 0.33 | 401 | **0.20** | **659** | **1.64×** |
| **Rudis → Rudis streaming `PSYNC2`** (`1M × 512 B`, `544 MiB`) | 1.25 | 436 | **0.85** | **641** | **1.47×** |
| **Rudis → Rudis native `DFLY FLOW`** (`1M × 512 B`, `544 MiB`) | 1.25 | 436 | **0.69** | **790** | **1.81×** |

> \* Row 1 reports decimal MB/s; rows 2–3 report binary MiB/s for the `544 MiB` dataset.

- **Valkey → Rudis live migration:** **1.06×** faster than Dragonfly v1.39, with a **0.39 ms** write cutover (**75×** faster) and automatic reverse-replication rollback if needed.
- **Rudis → Rudis `DFLY FLOW`:** **1.81×** faster than buffered `PSYNC2` and **+23.2%** faster than zero-disk streaming `PSYNC2`.
- **Trade-off:** `DFLY FLOW` requires both master and replica to be Rudis; when replicating from Redis or Valkey, Rudis automatically falls back to standard `PSYNC2` with zero-disk streaming RDB demux.

### Reproduce Yourself

```bash
cargo build --release
# Dual-channel replication under live write load (vs. Valkey 9.2.0 & Dragonfly v2.1)
python3 -u scripts/benchmark_replication_dual_channel.py \
  --keys 400000 --val-size 256 --threads 6 \
  --master-cpus 0-5 --replica-cpus 6-11 --client-cpus 12-17
# Live Valkey -> Rudis migration
python3 scripts/test_valkey_migration.py \
  --rudis-bin target/release/rudis \
  --valkey-bin /path/to/valkey-server \
  --dragonfly-bin /path/to/dragonfly
# End-to-end replication & DFLY FLOW test suite
cargo test --release --test e2e_replication -- --test-threads=1
```

---

## 6. Native Database CDC: Zero-Middleware PostgreSQL & MySQL Sync (`src/cdc.rs`)

Everything above moves data between Redis/Valkey and Rudis, but another ubiquitous production requirement is **keeping the cache layer synchronized with upstream relational databases (PostgreSQL and MySQL)**.

### 6.1 Why Traditional CDC-to-Cache Pipelines Hurt

The conventional pipeline strings together four separate systems: **Database → Debezium / Canal → Kafka → Custom Consumer → Redis**. In practice, this creates three recurring pain points:

1. **Heavy operational footprint:** Maintaining a simple "row mutation → cache update or invalidation" flow requires running and monitoring Debezium Connect, a Kafka cluster, and a dedicated consumer fleet.
2. **Latency amplification and fragile read-your-writes:** Every extra hop adds serialization and broker latency, and after a service commits a SQL transaction there is no built-in way to wait until the cache reflects that exact LSN before reading.
3. **Painful bootstrap and crash recovery:** Initial cache warming usually demands a separate backfill script, and consumer crashes require careful offset alignment to avoid stale or missed keys.

### 6.2 Rudis Native CDC Architecture

Rudis embeds a zero-dependency native CDC engine directly in the server (`src/cdc.rs`), managed via standard RESP commands (`CDC.CREATE`, `CDC.STATUS`, `CDC.LIST`, `CDC.PAUSE`, `CDC.RESUME`, `CDC.DROP`, `CDC.WAIT`) with no Debezium or Kafka middleware:

```text
  PostgreSQL (pgoutput v1 + rustls TLS + SNAPSHOT yes) ──┐
                                                         ├──► Shared Transport-Agnostic IR (CdcChange)
  MySQL (v10 Binlog v4 + rustls TLS + caching_sha2 +     │                    │
         SNAPSHOT yes) ──────────────────────────────────┘                    ▼
                                                               BufReader + Tx-Level Pipelined Loopback RESP
                                                                  (90,840 rows/s sustained in local bench)
                                                                              │
                                                        ┌─────────────────────┴─────────────────────┐
                                                        ▼                                           ▼
                                              MODE hash | invalidate                 Atomic LSN Checkpoint Persistence
                                            + CDC.WAIT <name> <lsn>                 (rudis_cdc_checkpoints_<port>.json)
```

Five design choices power the subsystem:

1. **Dual-Engine Native Wire Protocols (Zero External Drivers):**
   - **PostgreSQL `pgoutput` logical replication (v1):** Natively decodes `Relation`, `Insert`, `Update`, `Delete`, and `Commit` messages, with optional **`SNAPSHOT yes`** to run an initial consistent table snapshot before streaming live changes.
   - **MySQL v10 Row-Based Binlog v4:** Pure-Rust `mysql_native_password` and MySQL 8 default **`caching_sha2_password`** (`ring::digest::SHA256`) handshake plus `COM_BINLOG_DUMP` stream decoding `TABLE_MAP_EVENT`, `WRITE_ROWS_EVENT_V2`, `UPDATE_ROWS_EVENT_V2`, `DELETE_ROWS_EVENT_V2`, and `XID_EVENT`, optional **`COLUMNS`** mapping, and **`SNAPSHOT yes`** initial table snapshot via `COM_QUERY` + `ColumnDefinition41` (reporting progress via `snapshot_rows` in `CDC.STATUS`).
2. **Native `rustls` TLS for Managed Cloud Databases:**
   - A unified **`CdcStream`** transport handles PostgreSQL `SSLRequest` upgrades and MySQL `CLIENT_SSL` negotiation with **`sslmode=require|verify-ca|verify-full`** and custom CA bundles via **`sslrootcert`**, connecting directly to RDS, Cloud SQL, or Aurora without external TLS proxies.
3. **Shared `CdcChange` IR & Transaction-Level Pipelined Apply:**
   - Both PostgreSQL and MySQL decoders emit a single transport-agnostic **`CdcChange`** intermediate representation, sharing one downstream cache-apply pipeline.
   - Stream reads use **`BufReader`** to amortize syscalls, and each committed transaction is applied as a **transaction-level pipelined loopback RESP batch**, sustaining **90,840 rows/s** in local benchmarks.
4. **Cache Modes & Read-Your-Writes (`CDC.WAIT`):**
   - Supports **`MODE hash`** (materializes each row into a Redis Hash and `DEL`s on delete) and **`MODE invalidate`** (precisely `DEL`s the target key on any mutation for cache-aside workloads).
   - **`CDC.WAIT <name> <lsn> [timeout_ms]`** blocks until the subscription's applied LSN reaches or passes `<lsn>`, giving applications lightweight **read-your-writes** consistency without polling.
5. **Crash-Safe Atomic LSN Checkpoints:**
   - Committed LSN checkpoints are atomically persisted to **`rudis_cdc_checkpoints_<port>.json`** (write-temp + rename), enabling exact crash-safe resume across restarts without data loss or full re-scans.

```bash
# Run end-to-end CDC tests (PG pgoutput, MySQL Binlog v4, SNAPSHOT, CDC.WAIT, checkpoints)
cargo test --test e2e_cdc
```

---

*Previous: [Part 3: Collection Data Structures and Memory Packing](03-collection-data-structures-and-memory-packing.md) | Next: [Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling](05-cluster-ha-and-live-autoscaling.md) | [Series Index](README.md)*
