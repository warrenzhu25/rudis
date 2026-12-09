# How Rudis Works Internally — Complete Single-Page Edition (Parts 01–13)

> Automatically merged from the latest 13-part single-topic engineering blog series (`01-thread-per-core-and-io-uring.md` through `13-contributing-guide-and-codebase-map.md`).

---

## 目录 / Table of Contents

- Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh
- Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte
- Part 3: Collection Data Structures, Bit-Packed Strings, and Native Extensions
- Part 4: Forkless Persistence, Dual-Channel Replication, and Zero-Downtime Migration
- Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling
- Part 6: Taming Skew, 1.19M tx/s Striped Transactions, and Per-Core Lock-Free Lua
- Part 7: Beyond RAM — Per-Shard NVMe Tiered Storage and AI KV-Cache Offloading
- Part 8: Full-Text Search, HNSW Vector Graphs, Quantization, and the `perf` Optimization Journey
- Part 9: Messaging & Streaming — Thread-per-Core Pub/Sub, Streams, and Native Kafka `9092` with Chunked NVMe/S3 Tiering
- Part 10: Self-Driving Operations — Hardware Auto-Configure, `AUTOTUNE`, and Cloud Gray-Failure Self-Healing
- Part 11: Cloud-Native Rudis — Zero-Dependency S3, Kubernetes Operator, and One-Command DX
- Part 12: Testing, Chaos Engineering, and Engineering Discipline
- Part 13: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants

---

## Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh

*Part 1 of [How Rudis Works Internally](README.md).*

---

### 1. Background: The Single-Thread Ceiling and Three Ways to Use 16 Cores

Suppose you rent a 32-physical-core Linux VM, pin a Redis-compatible server to 16 physical cores, and
point `memtier_benchmark` at it from the other 16 cores with 64 connections and a pipeline depth of
16 (batching 16 commands per network round trip). If the server is Valkey 9.2 with `--io-threads 16`,
something revealing happens: `GET` scales respectably to **1.32M ops/s**, but `SET` hits a wall at
**563K ops/s**. Fifteen cores are busy reading sockets, parsing RESP (Redis's text-based wire
protocol) frames, and formatting replies, yet every single mutation still queues behind one
command-execution thread.

That single-thread ceiling is the oldest architectural tension in the Redis ecosystem. Redis's
single-threaded event loop is not an accident — it is the very reason multi-key commands (`MGET`,
`MSET`, `MULTI/EXEC`, Lua scripts) are effortlessly atomic. When only one thread ever touches the
hash table, nobody else is running to observe a half-finished state or race on a pointer.

The trouble begins the moment you want to use 16, 32, or 64 cores for command execution as well as
networking. Once multiple cores execute commands concurrently, you are forced to choose between two
fundamentally different worlds:

1. **Shared-state with locks:** Keep one giant hash table in shared memory and protect buckets or
   partitions with mutexes or read-write locks.
2. **Shared-nothing (thread-per-core):** Partition the keyspace so that each CPU core exclusively
   owns its own slice of data, and cores coordinate only by passing messages.

Why doesn't shared-state locking scale well for an in-memory key-value store? The answer lives in
the CPU cache hierarchy. On a modern server CPU, each physical core has private L1 and L2 caches,
and memory moves between cores in 64-byte **cache lines**. Whenever two cores contend on the same
lock — or even increment the same atomic counter — the hardware cache coherence protocol
(MESI/MOESI) invalidates that cache line in every other core's L1 cache and transfers exclusive
ownership across the interconnect. A local L1 cache hit takes ~1 ns; bouncing a contested cache line
across cores takes tens of nanoseconds and stalls the pipeline. For a `GET` or `SET` whose actual
hash-table lookup takes only a few dozen nanoseconds, lock contention quickly costs more than the
database work itself.

Before diving into Rudis's implementation, it helps to compare the three multicore designs in the
Redis ecosystem side by side:

| Dimension | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **Execution model** | 1 command thread + N I/O threads | Shared-nothing C++ fibers (Helio) on `io_uring` | Shared-nothing Rust async tasks (Monoio) on `io_uring` |
| **Connection balancing** | Main thread `accept()` → round-robin to I/O threads | Per-thread `SO_REUSEPORT` | Per-core `SO_REUSEPORT` (kernel 4-tuple hash) |
| **Cross-shard RPC** | None (one thread owns the whole keyspace) | Proactor fiber messages + VLL locking | Lock-free per-core-pair SPSC ring mesh + per-shard batching |
| **Cross-shard `MGET`/`MSET`** | Trivial (single-threaded) | VLL locks across touched shards | Optimistic 4-atomic seqlock with VLL fallback |
| **Replication wire** | Single-conn `PSYNC` + dual-channel | Custom per-shard `DFLY FLOW` | Standard Redis `PSYNC2` + dual-channel (+ master-side `DFLY FLOW`) |

**Valkey 9.2** bets on simplicity and zero cross-core coordination — a real advantage when a
workload fits inside one core's command budget. **Dragonfly v2.1** bets on shared-nothing C++ fibers
over `io_uring` (Linux's asynchronous ring-buffer I/O interface) with Very Lightweight Locking
(**VLL**, a deterministic lock-ordering scheme across shards) and custom `DFLY FLOW` replication.
**Rudis** bets on shared-nothing Rust async tasks on `io_uring`, aggressive **pipeline squashing**
(collapsing a batch of pipelined commands into at most one message per target shard), an optimistic
lock-free **seqlock** (a version-counter scheme that lets readers verify snapshot consistency
without taking locks) for cross-shard `MSET`/`MGET`, and wire-level compatibility with standard
Redis `PSYNC2` (incremental replication) and Cluster tooling.

---

### 2. Architecture & Data Structures: Inside a Single Rudis Core

When Rudis starts (`src/server.rs`), it spawns `N` worker OS threads (`--threads`, defaulting to
`min(available_cores, 8)`) and pins thread `i` to physical core `i`. Pinning prevents the OS
scheduler from migrating a worker to another core and instantly turning its hot L1/L2 hash-table
state cold. Each core becomes a self-contained mini-database with its own event loop, listening
socket, and disjoint slice of the keyspace:

```text
                       Client TCP / Unix Socket
                                  │
                  Linux Kernel SO_REUSEPORT (4-tuple)
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
         ┌──────────────────────┐    ┌──────────────────────┐
         │ Core 0 (pinned)      │    │ Core 1 (pinned)      │
         │ Monoio io_uring loop │    │ Monoio io_uring loop │
         │ Rc<RefCell<LocalDb>> │    │ Rc<RefCell<LocalDb>> │
         │   ├─ RudisFlatTable  │◄──►│   ├─ RudisFlatTable  │
         │   ├─ TierManager     │    │   ├─ TierManager     │
         │   └─ PubSub shard    │    │   └─ PubSub shard    │
         └──────────────────────┘    └──────────────────────┘
                   ▲                           ▲
                   └── Lock-free SPSC ring ────┘
                       (ShardMessage → CompactResp 64 B)
```

Four architectural primitives underpin every Rudis core:

#### 2.1 Coordinator-Free Ingress with `SO_REUSEPORT`

Instead of a central acceptor thread handing file descriptors over a queue (a bottleneck and wakeup
jitter source under connection storms), every core binds its own TCP listening socket on port `6379`
using **`SO_REUSEPORT`** — a Linux socket option that lets multiple threads bind the same port and
delegates load balancing to the kernel (it also shares a Unix domain socket listener when
`--unixsocket` is configured, using `/proc/self/fd` when paths exceed `SUN_LEN`). The Linux kernel
hashes each connection's 4-tuple (source/destination IP and port) and wakes the owning core's
`accept` loop directly.

#### 2.2 `io_uring` + Monoio: Compile-Time Shared-Nothing Isolation

Traditional `epoll` (Linux's readiness-based socket polling API) servers follow a **readiness**
model: call `epoll_wait()`, then issue separate `read()`/`write()` syscalls per ready socket. At
millions of ops/s, user-kernel transitions and mitigation costs show up prominently in CPU profiles.
Linux **`io_uring`** flips this to a **completion** model backed by two shared-memory ring buffers:

```text
User Space (Rudis Core i)                  Linux Kernel
┌───────────────────────────┐              ┌───────────────────────────┐
│ Push read/write/accept    │  SQ (ring)   │ Consume SQEs, perform     │
│ entries (SQEs) into ring  ├─────────────►│ async socket I/O          │
│                           │              │                           │
│ Harvest completed results │  CQ (ring)   │ Post completion entries   │
│ (CQEs) without syscalls   │◄─────────────┤ (CQEs) into ring          │
└───────────────────────────┘              └───────────────────────────┘
```

A Rudis core batches multiple Submission Queue Entries (SQEs) into the Submission Queue (SQ), kicks
the kernel once with `io_uring_enter`, and harvests Completion Queue Entries (CQEs) in user space.
If the environment blocks `io_uring_setup` (e.g., Docker's default seccomp profile returning
`EPERM`), Rudis probes once at startup and transparently falls back to Monoio's `epoll` driver.

Equally important is *how* Rudis drives `io_uring` in Rust. Work-stealing runtimes like **Tokio**
may migrate tasks across OS threads at any `.await`, forcing shared state into `Send + 'static`
wrappers (`Arc<Mutex<T>>` / `Arc<RwLock<T>>`) that put atomic bus instructions (`lock xadd`) and
locks back onto the hot path. Rudis instead runs **Monoio**, a strictly thread-per-core runtime.
Every client connection is a `!Send` task (a Rust marker meaning it cannot be moved across threads)
pinned to its accepting core, and **`LocalDb`** (each core's private database instance) lives inside
`Rc<RefCell<LocalDb>>` (a plain ~1 ns non-atomic integer refcount staying in L1 cache). **The Rust
compiler statically forbids any other core from touching Shard `i`'s hash table, NVMe tier file, or
Pub/Sub table** — turning shared-nothing isolation from a convention into a compile-time invariant.

#### 2.3 The Lock-Free SPSC Ring Mesh & Carry-the-Hash Routing

Between every ordered pair of cores `(src, dst)`, Rudis allocates a dedicated **Single-Producer,
Single-Consumer (SPSC) lock-free ring buffer**. With a single writer updating the tail and a single
reader updating the head, pushing or popping a message is a plain memory write plus a
`Release`/`Acquire` index update (memory-ordering guarantees that make the payload visible before
the index moves) — zero Compare-And-Swap (CAS) retry loops.

When Core 0 parses a command targeting `key`, Rudis's shard router (`Router::target_shard_and_hash`)
computes a single 64-bit hash `h` (honoring Redis Cluster `{hash_tag}` braces) and maps it to
`target`:
- `1/N` of the time (`target == 0`), Core 0 borrows `RefCell<LocalDb>` and executes synchronously in
  nanoseconds with zero channel hops.
- `(N-1)/N` of the time, Core 0 pushes `(slot, key_hash, Command)` into the SPSC ring for `target`
  and awaits a 64-byte stack-allocated **`CompactResp`** (Rudis's compact reply struct). Carrying
  `key_hash` in the message lets the owning shard jump straight into its **SIMD** (Single
  Instruction, Multiple Data — CPU vector instructions that compare 16 bytes at once) hash-table
  probe without hashing the key twice.

---

### 3. Bottlenecks & Optimizations: Defeating the Cross-Shard Tax

On a 16-core server, **15 out of every 16** single-key commands arrive on the wrong core. If a
client sends a 16-command pipeline in one TCP packet and the server dispatches each command across
the mesh sequentially, the ingress core pays 15 sequential cross-core round trips, 15 wakeups, and
15 cache-line bounces — running slower than single-threaded Valkey.

Rudis eliminates this cross-shard tax through two complementary hot paths: **pipeline squashing**
(`src/connection/squash.rs`, which merges a batch of pipelined commands into one message per target
shard) and **zero-copy standalone scatter-gather** (`src/router.rs`, which writes remote replies
directly into the caller's final slots without intermediate copies).

#### 3.1 Pipeline Squashing: Collapsing Mixed Batches Into One Parallel Fan-Out

Suppose a client on Core 0 sends this 5-command mixed pipeline in one TCP packet — mixing single-key
reads/writes, multi-key `MGET`/`DEL`, local/remote keys, and a read-after-write dependency:

```text
[0] SET user:101 "alice"       -> owns Shard 3
[1] MGET k:a k:b k:c           -> k:a on Shard 3, k:b on Shard 1, k:c on Shard 0
[2] DEL tmp:1 tmp:2            -> tmp:1 on Shard 1, tmp:2 on Shard 3
[3] GET user:101               -> owns Shard 3
[4] INCR hits                  -> owns Shard 0
```

1. **Drain & parse (`client_loop.rs`):** Drains up to 1,024 commands (`MAX_DRAIN_BATCH_CMDS`) or
   1 MiB (`MAX_DRAIN_BATCH_BYTES`) from the socket in one pass. When the batch contains no
   transactions, blocking, or control commands, execution enters the pipeline squasher
   (`try_squash_pipeline`).
2. **Single linear fold (`squash.rs`):** Allocates a reply array `responses: Vec<CompactResp>` (5
   slots) and reuses per-peer outbound queues (`remote_batches[target_shard]`):
   - `[0] SET user:101` appends `(slot=0, hash, Command::Set)` to `remote_batches[3]`.
   - `[1] MGET k:a k:b k:c` **folds into the exact same batch**: appends 3 scratch slots (`5, 6, 7`)
     to `responses[]`, records the slice `(orig_idx=1, start=5, len=3)` for later reassembly,
     executes local `k:c` inline into `responses[7]`, and pushes `k:a` / `k:b` as ordinary
     `Command::Get` entries to `remote_batches[3]` and `remote_batches[1]`.
   - `[2] DEL tmp:1 tmp:2` similarly appends scratch slots (`8, 9`), records an integer-sum merge
     entry, and pushes single-key `Del` entries into `remote_batches[1]` and `remote_batches[3]`.
   - `[3] GET user:101` appends to `remote_batches[3]` directly behind `[0] SET user:101`.
   - `[4] INCR hits` executes locally into `responses[4]`.

```text
Core 0 (Ingress) — after single linear pass in squash.rs:

  Executed locally right away:
    responses[4] = INCR hits      (Shard 0)
    responses[7] = GET k:c        (Shard 0, scratch slot for MGET)

  remote_batches[1] ──(1 msg)──► Shard 1:
    ├─ (slot=6) GET k:b
    └─ (slot=8) DEL tmp:1

  remote_batches[3] ──(1 msg)──► Shard 3 (strictly FIFO):
    ├─ (slot=0) SET user:101 "alice"
    ├─ (slot=5) GET k:a
    ├─ (slot=9) DEL tmp:2
    └─ (slot=3) GET user:101      <-- guaranteed to see "alice"!
```

3. **One parallel fan-out & one socket write:** Rudis flushes all populated per-shard queues in
   parallel — **exactly 2 batched messages**. Because both `[0] SET` and `[3] GET` target the same
   key (thus Shard 3) and every SPSC ring is strictly FIFO, `[3] GET` is guaranteed to observe
   `"alice"` with zero barriers. Once replies return, Core 0 stitches the folded `MGET` arrays and
   `DEL` counts back into `responses[0..5]` and issues one `io_uring` `write_all`.

On `MGET 10 random keys, pipeline 8` (80 keys across 16 shards), engines that spawn one multi-shard
transaction coordinator per `MGET` pay 8 separate coordinator allocations, ~64 remote messages, and
8 completion barriers. Rudis dissolves all 8 `MGET`s into at most **15 batched messages** and **1
cross-core round-trip stall** — the main reason Rudis reaches **1.02M ops/s** (**2.41x** Dragonfly
v2.1, **2.89x** Valkey 9.2).

#### 3.2 Standalone Scatter-Gather: Five Compounding Hot-Path Details (`src/router.rs`)

For unpipelined standalone `MGET`/`MSET`, Rudis's scatter-gather path (`begin_mget_resp` /
`begin_mset`) eliminates every avoidable allocation, copy, and wakeup:

```text
Ingress Core 0: MGET k0..k9 (standalone)
  1. Single-shard fast path?  --> all keys local: 0 channels, write directly to `out`
  2. Bucket keys into pooled batch vectors (0 Vec allocs)
  3. Acquire pooled `MgetDescriptor` (pre-allocated result slots + atomic remaining counter)
  4. Fire `ScatterMget` messages to touched remote shards (non-blocking)
  5. IMMEDIATELY execute local keys on Core 0 *while remote shards run in parallel*
  6. Spin briefly before parking on the async notification channel
  7. Each remote shard writes directly into its disjoint `descriptor.results[idx]` slot (0 merge copy)
  8. Serialize `descriptor.results[0..N]` into `out`, recycle descriptor + batch Vecs to pools
```

1. **Zero-copy disjoint result slots (`UnsafeCell<Option<Bytes>>`):** Remote shards write directly
   into their own disjoint indices of the shared descriptor's result array and decrement `remaining`
   with `Release` ordering — zero reply `Vec` allocation or merge copy.
2. **Overlapping local and remote work:** Core 0 dispatches remote messages *before* probing its own
   `LocalDb`, overlapping local lookup with remote SPSC transit.
3. **Adaptive spin-before-park (`cross_shard_spin()`):** Because an SPSC round trip takes only
   **1–3 µs**, parking immediately on a channel costs more than the lookup itself. Spinning briefly
   before awaiting the async wakeup channel eliminates almost all scheduler wakeups.
4. **Thread-local object pooling:** Batch vectors, descriptors, and notify channels are recycled per
   core.
5. **Bypassing the VLL transaction scheduler on the common path:** Multi-key reads and writes run
   lock-free unless a reader collides 3 times with a concurrent cross-shard write.

---

### 4. Deep Engineering Lessons

#### Lesson 1: Rescuing a −98% Cross-Shard `MSET` Collapse with a 4-Atomic Dekker Seqlock

Standalone cross-shard `MSET` and `MGET` must uphold Redis **snapshot isolation**: if Client A runs
`MSET k1 new1 k2 new2` across Shards 0 and 1 while Client B runs `MGET k1 k2`, Client B must never
observe a torn read `(new1, old2)`.

Our first implementation used Dragonfly-style **VLL (Very Lightweight Locking)** on every touched
shard for both `MGET` and `MSET`. It was 100% correct — and a performance catastrophe. Under
concurrent 10-key `MSET` traffic on 16 cores, each `MSET` touched half or more of the shards; any
two random `MSET`s overlapped on at least one shard, forming a global lock convoy that **collapsed
throughput by 98%**.

The breakthrough (`src/router.rs:456-520`) came from asking: *who actually needs to serialize
against whom?* Two uncoordinated concurrent `MSET`s on disjoint keys do not need to serialize
against each other (matching Redis's contract; strict writer-to-writer ordering uses `MULTI/EXEC` or
`{hash_tag}`). The only invariant is preventing torn `MGET`s. We replaced unconditional VLL locking
with a **4-atomic optimistic seqlock** paired with a **VLL fallback** after `XSHARD_READ_ATTEMPTS`
(`3`) failed retries to prevent reader starvation:

```rust
static XSHARD_WRITERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_LOCKFREE_WRITERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_LOCKED_READERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_EPOCH: AtomicU64 = AtomicU64::new(0);

const XSHARD_READ_ATTEMPTS: usize = 3;

impl XShardWriteGuard {
    pub fn lock_free() -> Option<Self> {
        XSHARD_LOCKFREE_WRITERS.fetch_add(1, Ordering::SeqCst);
        if XSHARD_LOCKED_READERS.load(Ordering::SeqCst) > 0 {
            XSHARD_LOCKFREE_WRITERS.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Some(Self { lock_free: true })
    }
}
```

The ordering of the first two lines is a classic **Dekker store-then-load** barrier:

```text
Writer (lock_free)                       Reader (XShardLockedRead::begin)
──────────────────                       ────────────────────────────────
1. XSHARD_LOCKFREE_WRITERS += 1 (SeqCst) 1. XSHARD_LOCKED_READERS += 1 (SeqCst)
2. load XSHARD_LOCKED_READERS   (SeqCst) 2. load XSHARD_LOCKFREE_WRITERS (SeqCst)

Dekker guarantee: at least one side MUST see the other's increment!
  • If writer sees LOCKED_READERS > 0  ──► writer backs off to VLL locks
  • If reader sees LOCKFREE_WRITERS > 0 ──► reader waits (20 µs async yield) until guard drops
```

Because `SeqCst` (sequentially consistent memory ordering) establishes a single total order, it is
mathematically impossible for both loads to observe `0`. In steady state, `XSHARD_LOCKED_READERS == 0`:
concurrent `MSET`s acquire **`XShardWriteGuard`** (the RAII guard shown above) with **zero locks**
(bumping `XSHARD_EPOCH` on entry and drop), and concurrent `MGET`s verify
`writers_before == 0 && epoch_before == epoch_after` in one lock-free round trip. Only after 3
consecutive collisions does a reader enter the locked-read fallback (`XShardLockedRead::begin()`),
drain in-flight lock-free writers, and acquire canonical-order VLL locks.

#### Lesson 2: The `BytesMut::split_to` 984 KiB Connection Retention Trap

While investigating a 30% CI flake in Redis's `unit/lazyfree` test (we cover the `slowlog` half in
[Part 2](02-storage-engine-and-memory.md)), we uncovered a subtle allocator retention bug in
`client_loop.rs`.

When a client sent a 1.04 MiB `SADD` command, the connection's `BytesMut` read buffer doubled to
**2 MiB**. Parsing called `buf.split_to(1.04 MiB)`, detaching the command slice and leaving
**984 KiB** of spare capacity attached to `buf`. At the end of the batch, our shrink guard checked
whether `buf.capacity()` exceeded the per-connection retention cap (`QUERY_BUF_KEEP_BYTES`):

```rust
if buf.capacity() >= QUERY_BUF_KEEP_BYTES { /* drop and replace with fresh small buf */ }
```

Because `QUERY_BUF_KEEP_BYTES` was `1 MiB`, `984 KiB < 1 MiB` slipped right under the threshold!
Every connection that had *ever* received a ~1 MiB command kept nearly 1 MiB pinned for the lifetime
of the socket. Lowering `QUERY_BUF_KEEP_BYTES` to **512 KiB** (`5db23c2`) and flushing **jemalloc**'s
(Rudis's memory allocator) per-thread cache when releasing large buffers (`df147da`) eliminated the
retention completely.

---

### 5. Benchmarks, Honest Trade-Offs & Reproduction

Measured on a **32-physical-core Linux VM** (16 physical cores pinned to the server, 16 physical
cores pinned to `memtier_benchmark`, SMT hyper-threading siblings idle, 64 connections, 1 KiB
values, median of 3 interleaved 5 s rounds) against **Dragonfly v2.1** and **Valkey 9.2.0**
(`--io-threads 16`):

| Workload (16 cores) | Rudis (ops/s) | Dragonfly v2.1 (ops/s) | Valkey 9.2 (ops/s) | vs. Dragonfly | vs. Valkey |
|---|---:|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2.61M** | 2.38M | 563K | 1.10x | **4.64x** |
| `GET`, pipeline 16 | **2.39M** | 1.63M | 1.32M | 1.47x | **1.82x** |
| `SET`, no pipeline | **544K** | 462K | 323K | 1.18x | **1.68x** |
| `GET`, no pipeline | **597K** | 472K | 508K | 1.27x | **1.18x** |
| `MGET` 10 random keys, pipeline 8 | **1.02M** | 424K | 353K | **2.41x** | **2.89x** |
| `DEL` 10 random keys, pipeline 8 | **851K** | 403K | 652K | **2.11x** | **1.31x** |

*(Note on methodology: earlier runs against Dragonfly v1.39 hit a v1.39 slow path on pipelined
`GET` >64 B that made Rudis look ~5x faster; re-running against Dragonfly v2.1 gives the accurate
`+47.3%` / `1.47x` figure above.)*

#### Honest Trade-Offs: Where Rudis Still Loses

1. **8 cores, unpipelined `SET` and 10-key `DEL`:** Valkey 9.2 edges out Rudis. Without enough cores
   to saturate Valkey's single execution thread — and without pipelining to amortize cross-shard
   hops — Valkey's zero-hop architecture wins.
2. **8 cores, 64 KiB–256 KiB `SET` (0.82x–0.88x of Valkey):** When a 128 KiB payload arrives on Core
   0 for a key owned by Core 5, Core 0 allocates the `Bytes` buffer from Core 0's jemalloc arena,
   and Core 5 later frees it on overwrite — paying a cross-thread jemalloc `free` on 7/8 writes. At
   **4 MiB** payloads (e.g., vLLM KV-cache blocks), raw memory bandwidth dominates and Rudis
   overtakes Valkey (**5.26 GB/s vs. 5.03 GB/s, 1.05x**).

#### Reproduce Yourself

```bash
cargo build --release
python3 scripts/benchmark_multicore_suite.py
```

---

*[Back to Series Index](README.md) · Next: [Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md)*

---

## Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte

*Part 2 of [How Rudis Works Internally](README.md).*

---

### 1. Background: Why Bytes-Per-Key Is Both Your Cloud Bill and Your Latency

In an in-memory database, **bytes per key is literally your cloud bill**. You can beat every
competitor by 2x on throughput, and production teams will still walk away if storing 100M keys
costs 30% more RAM. Worse, memory problems rarely appear in a 5 s microbenchmark — they ambush you
at 3 AM as a slow **RSS** (Resident Set Size — actual physical RAM held by the process) climb, a
stop-the-world **rehash** (resizing a hash table and moving existing keys) spike, or a "flaky" CI
test hiding a 3.5 MiB leak in plain sight.

Memory layout is also a **speed** problem. Reading from L1 cache takes ~1 ns, whereas a miss to
main DRAM takes 50–100 ns. Every pointer chase across heap allocations stalls the CPU waiting for
another 64-byte cache line. Pack metadata tightly and keep lookups contiguous, and you win on both
RAM footprint and throughput simultaneously.

When designing Rudis's per-shard hash table (`src/table.rs:2604`), we weighed three options:
porting Redis/Valkey's chained `dict`, cloning Dragonfly's **`DashTable`** (a segment-based hash
table that resolves collisions by displacing entries inside fixed buckets), or building a decoupled
hybrid (**`RudisFlatTable`**, Rudis's own flat per-shard hash table) tailored to Rust ownership and
fork-less snapshots:

| Design Axis | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **Growth / Resize** | Global 2x doubling (`ht[0]` → `ht[1]` incremental rehash) | Extendible hashing: split one fixed segment (~48 KiB) | Extendible hashing: split one 1,024-slot leaf segment (~48 KiB) + buddy merge |
| **Collision / Probing** | Heap-allocated linked-list chains (`dictEntry*` pointer chasing) | 2-choice 14-slot buckets + cuckoo-like **displacement** + 4 stash buckets | **16-byte SwissTable SIMD** linear group probing + 4 stash slots (no displacement) |
| **Entry Storage** | Separate heap `dictEntry` + `robj` + `sds` allocations | Stored **inline** inside bucket slots | **Decoupled**: 3 B probe metadata + dense `entries` arena |
| **Empty-Slot Cost** | 8 B bucket pointer + allocator fragmentation | Full bucket slot width (~16–24 B) | **Only 3 B** (1 B fingerprint + 2 B index) |
| **Snapshot Walk** | Pointer chasing + OS `fork()` | Sparse bucket scan across segments | **Contiguous entry-array scan** (skips zero empty hash slots) |

Classic chained hash tables pay two steep hardware taxes: pointer chasing across `bucket ->
dictEntry -> sds -> robj -> sds` (Redis's linked-list node, string header, and object wrapper)
destroys L1/L2 cache locality, and global table doubling keeps both `ht[0]` and `ht[1]` alive in
RAM during resizes.

---

### 2. Architecture & Data Structures: `RudisFlatTable` and the 40-Byte `RudisEntry`

#### 2.1 Extendible Hashing Without Global Rehashes

Like Dragonfly, Rudis eliminates global rehashes via **extendible hashing** — a two-level index:
- A small top-level **`directory`** array of length $2^{\text{global\_depth}}$, indexed by hash bits.
- Fixed-ceiling leaf tables (**`RawSegment`**, ~48 KiB each, fitting cleanly inside L1/L2 cache).

Multiple adjacent directory entries share a `RawSegment` until it fills up (~896 live keys). When
it splits, Rudis allocates **one** sibling `RawSegment`, increments both `local_depth`s by 1,
redistributes only those ~896 keys, and rewires the directory pointers:

```text
Before split (global_depth = 2):           After Segment A splits (local_depth 1 → 2):

directory (4 slots)                        directory (4 slots)
┌────┐                                     ┌────┐
│ 00 ├──────┐                              │ 00 ├─────► RawSegment A0 (local_depth=2)
├────┤      ▼                              ├────┤
│ 01 ├───► RawSegment A (local_depth=1)    │ 01 ├─────► RawSegment A1 (local_depth=2)
├────┤                                     ├────┤
│ 10 ├──────┐                              │ 10 ├──────┐
├────┤      ▼                              ├────┤      ▼
│ 11 ├───► RawSegment B (local_depth=1)    │ 11 ├───► RawSegment B  (untouched!)
└────┘                                     └────┘
```

Only when `local_depth == global_depth` does `directory` double (a tiny pointer array, not the keys
themselves). Every split completes in microseconds with zero global pause.

#### 2.2 Decoupled `RawSegment` + Bit-by-Bit `GET "user:42"` Walkthrough

Where Dragonfly stores entries *inline* inside 14-slot buckets using cuckoo-like displacement,
Rudis **decouples probing metadata from storage** inside each **`RawSegment`** (a fixed-capacity
leaf hash table with 1,024 main slots and 4 overflow stash slots):

```text
RawSegment (1,024 main slots + 4 stash slots)
┌──────────────────────────────────────────────────────────┐
│ ctrl:        [u8; 1024 + 16]   1 B/slot (EMPTY / DEL / H2)│  <-- probed 16 B at a time!
│ slot_idx:    [u16; 1028]       2 B/slot -> index in arena │
├──────────────────────────────────────────────────────────┤
│ entries:     Vec<RudisEntry>   40 B/live entry (dense!)   │
│ last_access: Vec<u16>          2 B/live entry (LRU / LFU) │
│ holes:       Vec<u64>          bitset of freed arena slots│
└──────────────────────────────────────────────────────────┘
```

*(Duplicating `ctrl[0..16]` at `ctrl[1024..1040]` lets a 16-byte **SIMD** — Single Instruction,
Multiple Data — load at any offset `0..1023` read 16 contiguous bytes with zero wrap-around
branches.)*

Decoupling delivers four compounding wins:
1. **Zero displacement complexity:** Inserts never evict or shuffle existing keys, keeping
   worst-case insert latency predictable and fork-less copy-on-write (CoW) snapshot cursors simple.
2. **Empty hash slots cost only 3 B instead of 42 B:** The hash layer runs at a comfortable
   **65–70% load factor** (~1.05 SIMD groups per lookup) while the 40-byte `entries` **arena** (a
   dense contiguous array storing live key-value records) stays **~95% dense**, recycling freed
   slots in O(1) via the `holes` bitset (a compact bitmap of deleted positions).
3. **Cache-hot SIMD probing:** Checking 16 candidate slots reads 16 contiguous 1-byte fingerprint
   tags (`ctrl`) in one L1 cache line and never touches a 40-byte **`RudisEntry`** (Rudis's
   key-value record) until a 7-bit H2 fingerprint matches.
4. **Contiguous snapshot iteration:** `BGSAVE`, `FULLRESYNC`, and `SCAN` walk the dense `entries`
   vector linearly without chasing pointers or stepping over empty buckets.

Tracing a concrete **`GET "user:42"`** (`src/table.rs:2295-2340`, `2777-2895`) with
`global_depth = 3` (`dir_mask = 7`) and mixed hash `h = 0x5A00_0000_0000_1694`:

```text
Bit slicing of h (64 bits, MSB -> LSB):
┌─────────────────────────┬──────────────────────────────┬─────────────────────────┐
│  bits 63..57 (7 bits)   │  bits 12..10 (global_depth)  │   bits 9..0 (10 bits)   │
│  (h >> 57) & 0x7F       │  (h >> 10) & dir_mask (7)    │   h & 1023 (SEG_CAP-1)  │
│  = 0x2D (45)            │  = 5                         │   = 660                 │
└────────────┬────────────┴──────────────┬───────────────┴────────────┬────────────┘
             │                           │                            │
             ▼                           ▼                            ▼
    1-byte H2 fingerprint         directory[5] -> seg_id=3     starting ctrl offset
    tag = 0x2D                    -> &self.segments[3]         idx = 660
```

1. **Locate segment:** `self.directory[5]` -> `&self.segments[3]`.
2. **16-way SIMD probe (`pcmpeqb` + `pmovmskb`):** Load `seg.ctrl[660..676]` into one 128-bit x86
   vector register (XMM) and compare all 16 bytes against `0x2D` in 2 CPU instructions:
   ```text
   offset:   0    1    2    3    4    5    6    7    8    9   10   11   12   13   14   15
   slot:   660  661  662  663  664  665  666  667  668  669  670  671  672  673  674  675
   ctrl: [0x11,0x7A,0x80,0x2D,0x05,0xFF,0xFF,0x19,0x2D,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF]
                         ^^^^                     ^^^^
                     tag match!               tag match! (1/128 false positive)
   ```
   `match_mask` has bits 3 and 8 set; **14 of 16 slots are eliminated immediately** without reading
   `slot_idx` or `entries`.
3. **Verify arena entry:** `trailing_zeros()` -> `offset = 3` -> `slot = 663` ->
   `arena_i = seg.slot_idx[663] = 412`. Compare `seg.entries[412].key == "user:42"`; on hit, stamp
   `seg.last_access[412] = lru_now()` and return `&seg.entries[412].value`.
4. **Early stop:** If no candidate matches and `empty_mask != 0` (slot 665 is `0xFF`), return
   `None` immediately. At 65–70% load, **~95% of lookups finish in the first 16-byte group**.

#### 2.3 Compile-Time-Enforced 40-Byte `RudisEntry`

At 10M keys, 8 bytes of accidental struct padding costs 80 MB of RAM. Rudis enforces exact sizes at
compile time (`src/table.rs:1426, 1661`, `src/compact.rs:84, 496`):

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche optimization
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

*(Rust's **niche optimization** reuses an unused bit pattern inside `CompactKey` to represent
`Option::None` at zero extra bytes.)*

- **`CompactKey` (24 B) — Rudis's Inline-TTL Key Representation:** Redis/Valkey maintain a separate
  `expires` hash table for TTL keys. Rudis embeds expiry directly inside `CompactKey`:
  - Keys `<= 23 B` without TTL live inline in `Inline23([u8; 23])` (0 heap allocs).
  - Keys `<= 18 B` *with* TTL use `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }` — a **40-bit
    millisecond deadline** (~34.8 years at 1 ms precision) with zero heap allocations.
  - Longer keys fall back to `Heap` / `HeapTtl` (prefixing an 8-byte deadline onto the same heap
    allocation so one cache miss fetches both key and TTL).
- **`CompactStr` (16 B) — Rudis's Bit-Packed String Value Representation:** Fits arbitrary binary
  `<= 15 B` inline, packs restricted ASCII/hex alphabets inline up to 30 B (covered in detail in
  [Part 3](03-collection-data-structures-and-memory-packing.md)), applies **SWAR** (SIMD Within A
  Register — packing multiple bit-fields inside a standard 64-bit integer) 7-bit heap packing when
  it crosses a jemalloc size class, promotes `>= 256 B` values lazily to `Shared(Box<Bytes>)` for
  zero-copy `GET`/replication, and supports optional **Adaptive LZF** (fast lossless compression,
  auto-enabled by `AUTOTUNE` at `>= 80%` memory pressure) for 40%–95% savings on compressible
  JSON/HTML/logs.
- **2-Byte Dual LRU/LFU Clock (`src/table.rs:1821-1860`):** `last_access: Vec<u16>` spends 2 B per
  entry (vs. Valkey's 3 B) to track eviction metadata, reusing those 16 bits for either a 16-bit
  **LRU** (Least Recently Used) second counter (~18.2 h wrap) or Redis's split 8-bit minute + 8-bit
  logarithmic **LFU** (Least Frequently Used) counter (`LFU_INIT_VAL = 5`).

---

### 3. Bottlenecks & Optimizations: Allocator Size Classes & Buddy Merging

#### 3.1 Why Rudis Beats Valkey by 204 B/Key (−15.2%) on 1 KiB Values

**Jemalloc size classes** dominate real-world RSS: like most high-performance allocators, jemalloc
rounds every heap allocation up to fixed bucket sizes (e.g., 32 B, 48 B, 1,024 B, 1,280 B), so
exceeding a boundary by even 1 byte wastes the entire unused tail. At **1 KiB** random binary
values, Rudis uses **1,142 B/key** vs. Valkey 9.2's **1,346 B/key** (−15.2%):

```text
Valkey 9.2 (1,024 B value):
  [sds header (5–9 B)] + [1,024 B payload] + ['\0' (1 B)] = ~1,034 B
  └── Crosses jemalloc's 1,024 B boundary!
      jemalloc rounds up to 1,280 B bin ──► 246 B wasted per key! (+ robj)

Rudis (1,024 B value):
  Box<[u8]> = exact 1,024 B (no prefix header, no null terminator)
  └── Lands cleanly inside jemalloc's 1,024 B bin ──► 0 B bin waste!
```

We apply the exact same jemalloc-bin discipline inside `CompactStr::heap_pack_pays` (the helper
that decides whether bit-packing a heap string is worthwhile): packing a 40 B string down to 35 B
saves zero RAM because *both* land in jemalloc's 48 B bin, so Rudis skips packing and avoids unpack
CPU. Packing a 36 B string to 32 B drops from the 48 B bin to the 32 B bin, saving a real 16 B per
key.

#### 3.2 Automatic Buddy Merging & Idle Compaction

After mass deletions, when two adjacent buddy segments drop to `<= 256` combined entries (far below
the ~896 split threshold to prevent ping-ponging), Rudis's background shrink pass (`shrink_step`)
automatically merges them back into one segment and frees the unused `RawSegment` metadata.

---

### 4. Deep Engineering Lessons

#### Lesson 1: The 30% `unit/lazyfree` CI Flake That Exposed a 3.5 MiB/Entry `slowlog` Leak

Redis's `unit/lazyfree` TCL test builds a 100K-element set via one giant `SADD`, calls `UNLINK`
(asynchronous background deletion), and asserts that RSS drops substantially. For weeks, it flaked
~30% of the time in CI. Rather than blaming jemalloc decay timing and lengthening the sleep, we
dumped allocator stats right after `UNLINK`: the 100K-element set *was* completely freed, yet
**3.5 MiB stayed permanently pinned**.

Tracing the allocation site led directly to `src/slowlog.rs` (Redis's ring buffer that records
commands exceeding a latency threshold). Because the 100K-argument `SADD` exceeded the slowlog
threshold, the recorder cloned all 100K arguments into a `Vec<Bytes>` and then trimmed it to
Redis's 31-argument cap with `argv.truncate(31)` — **without shrinking capacity**. In Rust,
`Vec::truncate` lowers `len` while leaving `capacity` untouched, trapping a 3.5 MiB empty backing
array in the slowlog ring until 128 newer slow commands evicted it.

Three targeted fixes solved it permanently:
1. Truncate `argv` *before* cloning (`2819ba4`) so slowlog never allocates >31 slots.
2. Flush jemalloc's thread-local cache (`thread.tcache.flush`, `df147da`) after lazyfree `UNLINK`
   and `FLUSH`.
3. Tune jemalloc's page-return timers (`dirty_decay_ms=1000, muzzy_decay_ms=0`, `d6eb604`) so freed
   pages return promptly to the OS — cutting 10M-key steady-state RSS by ~10% as a bonus.

#### Lesson 2: Eliminating 150+ MiB of `Vec` Doubling Spikes After `RawSegment` Splits (`5326374`)

At 10M keys, `RudisFlatTable` holds ~15,000 independent `RawSegment`s — any per-segment
over-allocation multiplies 15,000x. During bulk-load profiling, peak RSS spiked far above
`used_memory`.

Auditing segment insertion (`RawSegment::insert_at`) revealed a trap in Rust's default `Vec` growth:
when a segment split from ~896 keys into two ~448-key children, each child pre-allocated exact room
for those 448 entries. On the **very next** `self.entries.push(entry)`, `Vec` saw
`len == capacity == 448` and applied its default **2x doubling**, jumping straight from
`448 → 896` — allocating **448 empty 40 B slots (~18 KiB wasted per segment)**, or **>150 MiB**
across the table!

Replacing 2x doubling with bounded **64-entry `reserve_exact` step growth** (~2.5 KiB per step,
later enhanced with jemalloc size-class snapping in
[Part 3](03-collection-data-structures-and-memory-packing.md)) and tightening idle arena compaction
(`trim_step`) from 12.5% to 6.25% slack eliminated the spike completely while keeping 10M-key fill
time at **4.9 s**.

---

### 5. Benchmarks, Honest Trade-Offs & Reproduction

Measured on 8 threads with `scripts/benchmark_memory.py` using **incompressible random binary
bytes** (avoiding `DEBUG POPULATE`'s repeated-byte placeholder values that inflate compression
benchmarks):

| Dataset | Rudis (B/key) | Valkey 9.2 (B/key) | Dragonfly v1.39 (B/key) | vs. Valkey |
|---|---:|---:|---:|---:|
| **10M × 32 B** | **94.1** | 89.0 | **87.0** | +5.7% |
| **1M × 1 KiB** | **1.14K** | 1.35K | **1.12K** | **−15.2%** |

*(Total process RSS: 10M × 32 B — Rudis 0.90 GiB, Valkey 0.85 GiB, Dragonfly 0.87 GiB; 1M × 1 KiB —
Rudis 1.09 GiB, Valkey 1.27 GiB, Dragonfly 1.10 GiB. Exact 1 KiB averages: 1,142 vs. 1,346 vs.
1,116 B/key.)*

#### Honest Trade-Off: Exact Byte Budget at 32 B

At 32 B random binary values, Rudis's `94.1 B/key` RSS (`85.3 B/key` `used_memory`) breaks down as:
- `40 B` — `RudisEntry` (`24 B` `CompactKey` + `16 B` `RudisValue`)
- `2 B` — `last_access` LRU/LFU clock
- `~4.5 B` — `ctrl` + `slot_idx` amortized at 65–70% hash load
- `~2.5 B` — `entries` arena slack
- `32 B` — heap `Box<[u8]>` in jemalloc's 32 B bin
- `~13 B` — directory, segment headers, and jemalloc page metadata

Dragonfly's inline DashTable still leads by ~7 B/key on tiny incompressible 32 B values, while
Rudis populates 10M keys in **3.7–4.9 s vs. Valkey's 14.3 s** (**2.92x–3.86x** faster) and beats
Valkey by **15.2%** (−204 B/key) at 1 KiB.

#### Reproduce Yourself

```bash
cargo build --release
python3 scripts/benchmark_memory.py
```

---

*Previous: [Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh](01-thread-per-core-and-io-uring.md) · [Back to Series Index](README.md) · Next: [Part 3: Collection Data Structures, Bit-Packed Strings, and Native Extensions](03-collection-data-structures-and-memory-packing.md)*

---

## Part 3: Collection Data Structures, Bit-Packed Strings, and Native Extensions

*Part 3 of [How Rudis Works Internally](README.md).*

---

### 1. Background: Small-Object Density vs. Large-Collection Scalability

In [Part 2](02-storage-engine-and-memory.md), we opened up `RudisFlatTable` and showed how
extendible hashing and a compile-time-enforced 40-byte `RudisEntry` keep the top-level keyspace
fast and compact. Real Redis workloads, however, rarely stop at `GET` and `SET`. Production caches
and queues are packed with **small strings** (UUIDs, hex digests, short tokens), **hashes** with
field-level TTLs, **lists** used as bounded queues, **sets**, **sorted sets**, **blocking pops**,
**`SORT`**, and increasingly **JSON documents** and **probabilistic filters**.

Every collection data structure is a tug-of-war between two competing forces:
1. **Small-object density:** Millions of 10-field hashes, 20-element lists, or 64-byte strings
   where one extra `Box`, an unaligned `Vec` doubling, or a **jemalloc size-class** boundary
   (memory allocators round every allocation up to fixed bucket sizes, wasting the unused tail)
   quietly adds 20%–50% to your RAM bill.
2. **Large-collection scalability:** A single hash, set, or sorted set growing to hundreds of
   thousands of members without turning `HSET`, `SPOP`, or `ZADD` into an `O(N)` latency cliff.

---

### 2. Architecture & Data Structures

#### 2.1 Multi-Alphabet Bit-Packed Strings (`CompactStr`, `src/compact.rs`)

Both `RudisValue` (Rudis's tagged union for any value type, `src/table.rs:1381`) and **`CompactStr`**
(Rudis's string value struct, `src/compact.rs:713`) are compile-time asserted to **16 bytes**
(1-byte tag + 15 payload bytes). Using **bit-packing** — storing characters from a restricted
alphabet in 4–7 bits instead of a full 8-bit byte — lets Rudis fit up to 30 characters *inline with
zero heap allocation*:

| Encoding Tier | Length (B) | Bits/Char | Alphabet / Notes | Heap Alloc |
| :--- | :--- | :--- | :--- | :--- |
| Inline raw (`Inline15`) | `0..=15` | 8 | Arbitrary binary bytes | **0 B** |
| Inline 7-bit (`Packed17`) | `16..=17` | 7 | All ASCII (`0x00..=0x7F`), via 64-bit register bit-packing (SWAR) | **0 B** |
| Inline 6-bit (`Packed6A`/`6B`) | `18..=20` | 6 | Alphanumeric + `:-` or `_.` | **0 B** |
| Inline 5-bit (`Packed5A`/`5B`) | `21..=24` | 5 | Hex/ISO timestamps or lowercase + `:-_./ ` | **0 B** |
| Inline 4-bit (`Packed4`) | `25..=30` | 4 | Lowercase hex `0-9a-f` | **0 B** |
| Heap bit-packed (`HeapPacked*`) | `25..=255` | 4–7 | Enabled only when packed size drops to a **smaller jemalloc bin** | Exact packed buffer |
| Adaptive LZF (`HeapCompressed`) | `256..=16 MiB` | LZF | Optional (`string-compression yes` or `AUTOTUNE`); requires `>= 20%` savings + smaller bin | Compressed buffer |
| Raw heap / shared (`Heap`/`Shared`) | Any / `>= 256` | 8 | `Shared(Box<Bytes>)` promotes lazily on first read for zero-copy replies | Exact raw bytes |

#### 2.2 Hash: `SmallHash` → `PackedHash` on `PageStore` (`src/smallhash.rs`, `src/packedhash.rs`)

Hashes use a two-tier representation controlled by `hash-max-listpack-entries` (default **512**)
and `hash-max-listpack-value` (default **64 B**):

- **Small tier (`SmallHash`, Rudis's single-block compact hash):** Holds a single 8-byte pointer
  (`NonNull<u8>`) to one exact-sized heap block laid out as `[count: u32][len: u32][pairs...]`,
  where each pair uses **varint** (variable-length integer, 1 B for small lengths) prefixes:
  `[varint flen][field][varint vlen][value]`. Eliminating `Box<Vec<...>>` removes 32 bytes and one
  pointer chase; a 5 B field + 5 B value costs **12 B total**.
- **Large tier (`PackedHash`, Rudis's paged large hash):** Packs `[varint flen][field][value]` into
  4 KiB pages managed by **`PageStore`** (Rudis's bump-allocated page pool, `src/pagestore.rs:21`),
  indexed by a `hashbrown::HashTable<H>` holding 4-byte `u32` handles (`page << 12 | offset`,
  upgrading once to `u64` beyond $2^{20}$ pages). Page 0 lives inline inside `PageStore`.
  Same-length `HSET` overwrites in place; when half a page is marked dead, `PageStore::compact`
  slides live entries down and repoints their buckets.
- **Zero-overhead field TTL (`HEXPIRE` / `HPEXPIRE` / `HTTL` / `HPERSIST`):** Stored in a sparse
  side table (`hash_field_expires`). Hashes without field TTLs pay zero bytes and short-circuit on
  a single `is_empty()` check. Expired fields emit Redis-compatible `hexpired` / `del`
  notifications.

#### 2.3 List: `PackedList` & `SmallCollectionArena` (`src/packedlist.rs`, `src/allocator.rs`)

Instead of `VecDeque<Bytes>` (32 B per element handle), **`PackedList`** (Rudis's chunked list
structure) stores a `VecDeque<Chunk>` tuned for jemalloc and zero-copy large items:

```text
PackedList { chunks: VecDeque<Chunk>, len: usize }
  ├── Chunk::Packed(Vec<u8>)   // <= 63 B items, max 4,092 B payload + 4 B hdr = 4,096 B exact
  │     [count: u16][head: u16][ ... free gap ... ][len][bytes][rev_len][len][bytes][rev_len]
  │                                                ▲ buf[head..]
  └── Chunk::Big(Bytes)        // > 63 B items: shared zero-copy without copying
```

Each packed entry stores `[varint len][bytes][reversed varint len]` for O(1) bidirectional walking.
`LPUSH` writes into the gap before `head` in amortized O(1); `LPOP` simply advances `head`. Putting
the 4-byte header inside the `Vec<u8>` keeps `Chunk::Packed` at 24 B (fitting alongside `Bytes` in
a 32 B enum without boxing) and caps full chunks at exactly **4,096 B** (avoiding a 5,120 B
jemalloc round-up).

#### 2.4 Set: `SmallSetEntry` → `Box<PackedSet>` (`src/table/set.rs`, `src/packedset.rs`)

Sets promote at `SMALL_SET_LIMIT = 64`:

```rust
pub enum RudisSet {
    Small(Vec<SmallSetEntry>),               // <= 64 members: { hash: u64, member: CompactKey }
    Full(Box<crate::packedset::PackedSet>),  // > 64 members: boxed to keep RudisSet at 24 B
}
```

In `Small`, caching a 64-bit `hash` lets `SADD`/`SISMEMBER`/`SINTER` reject mismatches with one
integer compare before touching member bytes. `Full` packs members into `PageStore` pages indexed
by 4-byte `u32` handles.

#### 2.5 Sorted Set (ZSet): `PackedZSet` → `Box<ZIndex>` (`src/packedzset.rs`, `src/zindex.rs`)

- **Small tier (`PackedZSet`, Rudis's single-buffer compact ZSet, `<= 128` entries and `<= 64 B`
  members):** Packs the entire ZSet in strictly ascending `(score, member)` order inside one
  contiguous byte buffer: `[score: 8 B f64 LE][mlen: varint][member: mlen bytes]`. A 20-member ZSet
  with 16 B members fits in **500 B** (one 512 B jemalloc class).
- **Large tier (`ZIndex`, Rudis's single-copy large ZSet index):** Stores each `(score, member)`
  *once* in `PageStore<H>`, indexed by two lightweight 4-byte handle structures: a hash table for
  O(1) `ZSCORE` lookups and a two-level deque of sorted handle runs (up to 127 handles per run,
  allocating 128 × `u32` = exact **512 B** jemalloc class). `ZADD` score updates rewrite 8 bytes in
  place and move only a 4-byte handle; `ZPOPMIN`/`ZPOPMAX` are O(1); `ZRANK`/`ZRANGE` skip runs in
  `O(len / 127)`.

#### 2.6 Cross-Shard Blocking (`BlockHub`) & `SORT` (`src/block.rs`, `src/connection/command/keys.rs`)

All blocking commands (`BLPOP`/`BRPOP`/`BLMPOP`, `BLMOVE`, `BZPOPMIN`/`BZPOPMAX`, `XREAD BLOCK`)
coordinate through a per-port **`BlockHub`** (Rudis's blocking-command registry):
- **Zero-overhead unblocked fast path:** Checking for waiters is a single `Relaxed` atomic integer
  load (no memory fence); when idle, `LPUSH`/`RPUSH`/`ZADD`/`XADD` never touch a mutex.
- **FIFO wakeup & cross-shard `BLMOVE`:** Waiters park on `flume` (multi-producer Rust) channels
  keyed by `(db_idx, key)`. For cross-shard `BLMOVE`, the hub reserves an element and wakes the
  client to execute the move atomically across both shards.
- **Cluster safety (`unblock_lost_slots`):** Migrating a slot immediately unblocks waiting clients
  with `-MOVED`, preventing infinite hangs on `timeout = 0` blockers.

`SORT` / `SORT_RO` work uniformly across Lists, Sets, and ZSets — enforcing cluster slot rules,
resolving `BY` string/hash patterns, numeric/`ALPHA` sorting, `LIMIT`, multi-`GET` projections, and
atomic `STORE`.

#### 2.7 Native JSON & Probabilistic Data Structures (`src/json.rs`, `src/probabilistic.rs`)

In Redis, `JSON.*`, **Bloom Filters** (`BF.*`, space-efficient membership sets with zero false
negatives), **Cuckoo Filters** (`CF.*`, membership filters that also support deletions),
**Count-Min Sketch** (`CMS.*`, streaming frequency estimators), and **Top-K** (`TOPK.*`, heavy-hitter
trackers) are **external C modules** (`RedisJSON`, `RedisBloom`) with **FFI** (Foreign Function
Interface) marshalling overhead and separate build/persistence glue. Rudis compiles all of them
**natively in Rust** inside the core engine:
- **Zero module boundary:** Values live directly in `LocalDb`, serialize natively into RDB and AOF,
  and replicate identically across `PSYNC2`, `DFLY FLOW`, and `ASM` slot migrations.
- **Adversarial input hardening:** `JSON.*` enforces a 128-segment path cap and bounded recursion
  depth to block stack-overflow DoS; probabilistic filters validate capacity and error-rate bounds
  up front so hostile parameters cannot trigger multi-gigabyte OOM allocations.
- **Trade-off:** Compiling them natively adds ~2 MB to the binary; deployments wanting a strict
  vanilla-Redis command surface can disable them via `--enable-experimental-commands no`.

---

### 3. Bottlenecks & Optimizations

1. **Jemalloc size-class snapping in `RawSegment::grow_arena` (`src/table.rs:2111-2136`, the
   function that expands a hash segment's dense entry array):** Fixed growth steps frequently
   requested awkward byte counts (e.g., 25,000 B) that jemalloc rounded up to 28 KiB or 32 KiB —
   wasting up to **8 KiB per segment**. Snapping the target size up to jemalloc's exact size class
   (512 B, 2 KiB, 4 KiB, 8 KiB steps) and dividing by `40` (`size_of::<RudisEntry>()`) made every
   allocated byte usable and cut 64 B ASCII string **ΔPSS** (Delta Proportional Set Size — net
   physical RAM added by the dataset) from `139 B/key` down to **`118 B/key` (−15.4%)**.
2. **Zero-allocation `HGETALL` & direct `CompactStr` RESP serialization:**
   - Old `HGETALL` on a 10-field hash allocated a `Vec<(Bytes, Bytes)>`, 20 `Bytes` copies, and
     formatting buffers (**41 heap allocations per call**). Rudis's streaming serializer
     (`write_hgetall_resp`) writes borrowed `&[u8]` slices straight from `SmallHash` or `PackedHash`
     into the output buffer with **0 heap allocations**.
   - On `GET`, `CompactStr::write_resp_bulk` unpacks bit-packed heap strings straight into the
     connection output buffer; on `SET`, `try_overwrite_in_place` repacks same-length compatible
     strings into the existing heap block with zero `malloc`/`free`.
3. **Exact-fit `PackedList` pre-sizing & `SmallCollectionArena` recycling:** Push helpers pre-size
   single-chunk writes exactly; when `LPOP`/`RPOP`/`LMOVE` empties a collection, its shell returns
   to the shard's thread-local **`SmallCollectionArena`** (a reusable empty-shell pool) instead of
   thrashing the allocator on high-churn queues.

---

### 4. Deep Engineering Lessons

#### Lesson 1: Rust Enum Sizing & `PackedZSet` (−28.5% ZSet ΔPSS)

In Rust, an `enum` is always sized to its **largest variant**. Before we boxed `RudisSet::Full` and
`RudisZSet::Full`, every 3-member small set or 20-member small ZSet carried `size_of::<ZIndex>()`
(~256 B) of dead inline space! Boxing `Full(Box<ZIndex>)` shrank `RudisZSet` to **32 B**, and
replacing `Vec<(OrderedScore, CompactKey)>` (1,024 B for 20 members) with contiguous `PackedZSet`
(500 B) cut 50K×20 ZSet ΔPSS by **−28.5%** (`48.0 MB` → **`34.3 MB`**), matching Dragonfly v2.1
(`33.9 MB`).

#### Lesson 2: The `PackedSet::spop` 1.50 ms p99 Tail-Latency Cliff

During benchmarking, draining a 200K-member set with `SPOP 200` spiked *other* clients' p99 on the
same core to **1.50 ms**. Because `PackedSet` uses an open-addressed `HashTable`, every `SPOP`
call restarted its scan from bucket `0` — repeatedly walking tens of thousands of already-emptied
buckets! Adding a persistent scan cursor (`pop_cursor`, `src/packedset.rs:30, 108-120`) turned a
full drain into a single linear pass across the table.

---

### 5. Benchmarks, Honest Trade-Offs & Reproduction

Measured on a **32-physical-core Linux VM** (ΔPSS read from Linux `/proc/<pid>/smaps_rollup`,
persistence disabled, fresh process per scenario, after jemalloc dirty-page decay):

#### 5.1 Small-String ΔPSS (500K Keys, 4 Shards)

| Workload (500K keys) | Rudis (B/key) | Valkey 9.2 (B/key) | Dragonfly v2.1 (B/key) | Encoding | vs. Valkey |
| :--- | ---: | ---: | ---: | :--- | ---: |
| **15 B ASCII** | **69.6** | — | — | Inline (0 heap) | — |
| **30 B hex** | **69.4** | — | — | 4-bit inline (0 heap) | — |
| **32 B hex** | **86.0** | — | — | 4-bit heap (16 B bin) | — |
| **48 B ASCII** | **103** | 102 | — | 7-bit heap | +1.0% |
| **64 B ASCII** | **118** | 117 | 119 | 7-bit heap | +1.0% |
| **64 B hex** | **103** | 117 | — | 4-bit heap (32 B bin) | **−12.2%** |

*(64 B ASCII improved from 139 B/key to 118 B/key after `grow_arena` snapping; 64 B hex saves
14.2 B/key over Valkey 9.2.)*

#### 5.2 Full Collection ΔPSS (8 Threads, [`docs/benchmarks/memory_footprint.md`](../benchmarks/memory_footprint.md))

| Scenario | Raw (MB) | Rudis (MB) | Valkey 9.2 (MB) | Dragonfly v2.1 (MB) | vs. Valkey | vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **200K Strings × 1 KiB** | 197 | 217 | 254 | **193**\* | **−14.8%** | +12.4% |
| **100K Hashes × 10 fields** | 39.0 | 53.2 | **47.1** | 51.9 | +12.9% | +2.4% |
| **50K ZSets × 20 members** | 23.3 | 34.3 | **23.5** | 33.9 | +46.0% | +1.2% |
| **50K Lists × 20 items** | 30.9 | 48.3 | **38.7** | 51.9 | +24.8% | **−7.0%** |

*\* The 1 KiB scenario writes repeated `"v" * 1024`, triggering Dragonfly's inline compression; on
incompressible 1 KiB bytes Dragonfly rises above 1.0x while Rudis stays flat at 1.10x.*

#### Honest Trade-Offs: Where Valkey Still Wins

1. **Variable-width integer encoding in `listpack` (Valkey's serialized byte array for small
   collections):** On `50K ZSets × 20` (**23.5 MB** vs. Rudis's **34.3 MB**), Valkey encodes small
   integer scores in 1–4 B; Rudis keeps fixed 8 B IEEE-754 `f64` for branchless comparisons and
   exact float round-tripping.
2. **Single-table `kvobj` (Valkey's fused key/value object) vs. per-shard segment slack:** Valkey
   9.2 fuses key/value metadata inside one shared table; Rudis pays a small per-shard `RawSegment`
   + `SmallCollectionArena` overhead in exchange for lock-free multi-core scaling and fork-less
   snapshots.
3. **Pure-integer Sets:** Rudis omits a specialized `intset` (Redis's sorted integer array for
   all-integer sets), trading extra RAM on 100% integer sets for unified
   `SINTER`/`SRANDMEMBER`/`SPOP` code paths.

#### Reproduce Yourself

```bash
cargo build --release
python3 scripts/benchmark_memory.py
python3 scripts/benchmark_subsystems.py
```

---

*Previous: [Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md) · [Back to Series Index](README.md) · Next: [Part 4: Fork-less Persistence, Parallel Replication, and Zero-Downtime Migration](04-persistence-replication-and-zero-downtime-migration.md)*

---

## Part 4: Forkless Persistence, Dual-Channel Replication, and Zero-Downtime Migration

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

### 1. Background: Why `fork()` Hurts and How `PSYNC2` Works

#### The Hidden Cost of `fork()` Page-Level CoW

Every Linux process owns a hierarchy of page tables mapping virtual addresses to physical 4 KiB DRAM frames. When a 64 GiB Redis instance calls `fork()`, the kernel does not copy 64 GiB of data immediately; it duplicates the parent's page tables into the child and marks every writable page read-only in both processes. Two penalties follow immediately:

1. **The `fork()` stall itself:** A 64 GiB heap backed by 4 KiB pages requires ~16 million page-table entries (~128 MiB of page tables). Walking and duplicating them happens synchronously inside `fork()` while the event loop is frozen for tens or hundreds of milliseconds.
2. **256× memory amplification on writes:** Mutating an 8-byte counter or a 16-byte key triggers a hardware page fault because the MMU tracks permissions at **4 KiB granularity**. The kernel must allocate and copy an entire 4,096-byte page. Because hash table keys scatter randomly across the heap, mutating 5–10% of keys during a 5-second `BGSAVE` often dirties almost every page in the process—explaining why Redis runbooks advise keeping 50% of RAM free.

For a shared-nothing, thread-per-core engine like Rudis, POSIX `fork()` only clones the calling thread, leaving every other shard's allocator arenas and kernel `io_uring` rings unusable in the child. We needed an architecture that never calls `fork()`.

#### How `PSYNC2` Works on the Wire

Rudis is 100% wire-compatible with Redis/Valkey `PSYNC2` in both directions. When a replica connects to a master, it sends `PSYNC <replid> <offset>`:

- **Partial resync (`+CONTINUE`):** The master maintains a fixed-size circular replication backlog tagged with monotonically increasing byte offsets. If the replica's `<offset>` still sits inside the backlog, the master streams only the missed bytes.
- **Full sync (`+FULLRESYNC <replid> <offset>`):** If the replica is brand new or fell behind the backlog, the master sends a complete point-in-time RDB snapshot followed immediately by every live write that arrived during the transfer. In **diskless replication**, the master streams the RDB directly onto TCP framed as `$EOF:<40-hex-mark>\r\n<rdb bytes><40-hex-mark>`, followed seamlessly by the live RESP stream.

---

### 2. Architecture: Forkless CoW, Dual-Channel Replication, and Zero-Disk Streaming

#### Userspace Key-Level CoW (`AofImage`)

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

#### Dual-Channel Replication (`repl-rdb-channel yes`, Default ON)

In traditional single-connection `PSYNC2`, live writes arriving during a full sync cannot be transmitted until the entire RDB finishes transferring, so they accumulate in the master's per-replica output buffer (`client-output-buffer-limit replica`, the memory cap on queued writes before the master disconnects a lagging replica).

Rudis implements Valkey 8 / Redis 8-compatible **dual-channel replication** (enabled by default via `repl-rdb-channel yes`): the replica opens a second TCP connection dedicated solely to the bulk RDB stream, freeing the primary replication socket to drain live writes into the replica's buffer immediately as they happen.

#### Zero-Disk Streaming RDB Demux & Parallel `DFLY FLOW`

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

### 3. Bottlenecks & Optimizations

#### Profiling Full Sync: Cutting Wall-Clock Time by 3.14× (`9825e1c`)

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

#### Vectorized LZF Decompression

Replacing byte-by-byte `Vec::push` in the RDB LZF decoder with safe Rust SIMD primitives—`resize` (`memset` for `back == 1`), `extend_from_within` (`memcpy` for `back >= len`), and exponential doubling—cut RDB load CPU by **>3×** and reduced Adaptive LZF `GET` overhead to **+8%** while saving **−80.8% `used_memory`** and **−64.4% RSS** on JSON workloads.

---

### 4. Deep Engineering Lessons

#### Lesson 1: Why In-Memory `Vec<u8>` Lost to Disk by 35% — And How `memfd_create` Won (`2e65902`)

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

#### Lesson 2: Multi-DB `SELECTDB` Framing & Shared `AofImage` Stream Corruption (`2249e22`)

Interleaving parallel shard RDB chunks requires every chunk to carry a 2-byte `SELECTDB` opcode (`0xFE <db>`) so multi-DB keys stay bound to the right logical database in both standard RDB loaders and `StreamingRdbDemuxer`.

The night we landed parallel shard full sync, CI immediately failed `unit/cluster/atomic-slot-migration`. Why? `AofImage` is shared across three subsystems: `BGSAVE` (binary RDB), replica full sync (binary RDB), and Atomic Slot Migration (`AofImage::start_migration`, which emits text RESP `RESTORE` commands). Injecting raw binary `0xFE 0x00` into ASM's text RESP stream instantly broke protocol framing on the destination node.

Guarding `SELECTDB` emission with `self.migration.is_none()` preserved multi-DB safety for binary RDB streams while keeping RESP migration streams clean—a sharp reminder that shared streaming iterators must make wire-format boundaries explicit in the type or state machine.

#### Lesson 3: Single-Connection `PSYNC` Disconnect Storms Under 60 MB/s Write Load

Under a continuous **60 MB/s** write stream with a 32 MB `client-output-buffer-limit replica`, single-connection `PSYNC` entered a fatal loop: before the RDB finished transferring, buffered live writes overflowed the 32 MB cap, the master disconnected the replica to avoid OOM, and the replica immediately reconnected to restart full sync—repeating **13–18 times** without ever linking. With dual-channel replication (`repl-rdb-channel yes`), live writes drain immediately on the primary socket while the bulk RDB streams on the second socket, linking on the **first attempt in ~2.30 s** with zero disconnects.

---

### 5. Benchmarks & Trade-Offs

#### Dual-Channel Full Sync Under Live Write Load (Valkey 9.2.0 & Dragonfly v2.1)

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

#### Forkless `BGSAVE` & Cold Load Under Active Writes (Historical: Valkey 8.1.9 & Dragonfly v1.39)

Measured on **1M × 1 KB** incompressible random keys (~1 GB on real NVMe, 8 physical cores; full report in [`docs/benchmarks/rdb_snapshot.md`](../benchmarks/rdb_snapshot.md)):

| Engine (8 Cores) | Idle Save (s) | Save BW (MB/s) | Active `SET` (ops/s) | Retention (%) | P99 (ms) | P99.9 (ms) | CoW +PSS (MB) | Cold Load (s) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rudis 0.1.0 (RDB)** | **1.97** | 504 | **1.31M** | **90.5** | **1.01** | **2.72** | **52.5** | **1.04** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 | 126 | 194K | 45.4 | 7.78 | 16.9 | 224 | 2.97 |
| **Valkey 8.1.9 (8×1 Multi-Proc)** | 1.25 | 792 | 1.64M | 87.0 | 0.75 | 3.71 | 941 | 0.40 |
| **Dragonfly v1.39 (RDB)** | 17.4 | 57.1 | 728K | 80.2 | 1.18 | 4.00 | 729 | 2.78 |
| **Dragonfly v1.39 (Native DFS)** | 4.52 | 197 | 624K | 72.0 | 1.65 | 5.38 | 29.0 | 0.38 |

Valkey 8×1 multi-process achieves fast idle save (`1.25 s`) and cold load (`0.40 s`), but when active writes run during `BGSAVE`, all 8 processes `fork()` simultaneously and spike memory by **+941 MB** (`+70.6%`, nearly 2× RAM). Rudis keeps a single endpoint and standard `dump.rdb`, retains **90.5%** write throughput, and holds CoW overhead to **+52.5 MB** (`+4.8%` — **17.9×** smaller than Valkey 8×1 and **13.9×** smaller than Dragonfly RDB's `+729 MB` / `+67.0%`).

#### Zero-Downtime Valkey Migration & Parallel `DFLY FLOW` (8 Cores)

| Scenario (8 Threads) | Baseline (s) | Baseline BW (MB/s\*) | Optimized (s) | Optimized BW (MB/s\*) | Gain |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Valkey → Rudis live migration** (`201K` keys, `133 MB`) | 0.33 | 401 | **0.20** | **659** | **1.64×** |
| **Rudis → Rudis streaming `PSYNC2`** (`1M × 512 B`, `544 MiB`) | 1.25 | 436 | **0.85** | **641** | **1.47×** |
| **Rudis → Rudis native `DFLY FLOW`** (`1M × 512 B`, `544 MiB`) | 1.25 | 436 | **0.69** | **790** | **1.81×** |

> \* Row 1 reports decimal MB/s; rows 2–3 report binary MiB/s for the `544 MiB` dataset.

- **Valkey → Rudis live migration:** **1.06×** faster than Dragonfly v1.39, with a **0.39 ms** write cutover (**75×** faster) and automatic reverse-replication rollback if needed.
- **Rudis → Rudis `DFLY FLOW`:** **1.81×** faster than buffered `PSYNC2` and **+23.2%** faster than zero-disk streaming `PSYNC2`.
- **Trade-off:** `DFLY FLOW` requires both master and replica to be Rudis; when replicating from Redis or Valkey, Rudis automatically falls back to standard `PSYNC2` with zero-disk streaming RDB demux.

#### Reproduce Yourself

```bash
cargo build --release
## Dual-channel replication under live write load (vs. Valkey 9.2.0 & Dragonfly v2.1)
python3 -u scripts/benchmark_replication_dual_channel.py \
  --keys 400000 --val-size 256 --threads 6 \
  --master-cpus 0-5 --replica-cpus 6-11 --client-cpus 12-17
## Live Valkey -> Rudis migration
python3 scripts/test_valkey_migration.py \
  --rudis-bin target/release/rudis \
  --valkey-bin /path/to/valkey-server \
  --dragonfly-bin /path/to/dragonfly
## End-to-end replication & DFLY FLOW test suite
cargo test --release --test e2e_replication -- --test-threads=1
```

---

*Previous: [Part 3: Collection Data Structures and Memory Packing](03-collection-data-structures-and-memory-packing.md) | Next: [Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling](05-cluster-ha-and-live-autoscaling.md) | [Series Index](README.md)*

---

## Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling

*Part 5 of [How Rudis Works Internally](README.md).*

Running a single master with two replicas (**1M+2R**) in production on Redis or Valkey carries an operational tax every SRE knows well: you either deploy **three separate Redis Sentinel daemons** (Redis's external monitoring processes that watch a master and promote a replica if it fails) alongside your three data nodes—doubling process count, config syntax, monitoring surfaces, and TLS certificate rotations—or you deploy a **6-node Redis Cluster** (3 masters + 3 replicas), because Redis Cluster only lets slot-holding masters vote in failover elections.

And once you *do* run a sharded cluster, live elasticity becomes the next bottleneck. Traffic spikes demand horizontal **Scale-Out (`3M → 4M`, 3 masters to 4 masters)**, off-peak hours demand **Scale-In (`4M → 3M`)**, yet legacy per-key `MIGRATE` takes tens of seconds per 25 MB, breaks multi-key commands with `-TRYAGAIN`, and triggers `ASK` redirect storms.

This fifth part of the series covers Rudis's cluster and HA stack across five stages:

1. **Background:** Redis Cluster primitives from first principles, why 1M+2R traditionally requires Sentinel, and why legacy `MIGRATE` hurts live autoscaling.
2. **Architecture:** Zero-Sentinel 1M+2R HA (`cluster-replica-votes yes`, a config flag that lets replicas vote when fewer than 3 masters exist), minority-partition `CLUSTERDOWN` fencing, and forkless stepped-CoW Atomic Slot Migration (ASM).
3. **Bottlenecks & Optimizations:** Cutting ASM `PING` stalls from `2.40 s` to `<0.50 s`, tuning `250 µs / 128 KiB` cooperative pacing, and eliminating synchronous `fsync()` (forcing buffered writes to physical disk) from the slot handoff window.
4. **Deep Engineering Lessons:** Crash-safe `nodes.conf` durability without stalling `io_uring`, and cooperative pacing + 64 MiB backpressure in stepped CoW migration.
5. **Benchmarks:** 3-round HA `SIGKILL` chaos (`3.42 s` **RTO** — Recovery Time Objective, the time from master crash until a new master accepts writes — with 0 lost **`WAIT 1`** writes, where each write blocks until acknowledged by at least 1 replica) and 3-way live autoscaling (`0.24 s` Scale-Out, **3.66×** Dragonfly / **107×** Valkey; `0.23 s` Scale-In, **1.36×** Dragonfly / **360×** Valkey).

---

### 1. Background: Redis Cluster Primitives & Legacy Resharding Pain

#### Redis Cluster in Four Moving Parts

Redis Cluster operates without external coordinators like ZooKeeper or etcd by combining four mechanisms:

1. **16,384 hash slots & hash tags:** Redis Cluster divides the keyspace into 16,384 fixed logical partitions called **hash slots**; every key maps to `slot = CRC16(key) mod 16384`. If a key contains curly braces (`user:{42}:profile`, `user:{42}:cart`), only the substring inside the first `{...}` is hashed, pinning related keys to one slot for atomic multi-key commands.
2. **Gossip (`PING`/`PONG`, `PFAIL` → `FAIL`):** Nodes exchange binary heartbeats over the cluster bus (`client_port + 10000`). A peer silent past `cluster-node-timeout` becomes subjectively `PFAIL`; once a majority of voting nodes agree, it is promoted to objective `FAIL` and broadcast cluster-wide.
3. **Epochs & offset-ranked voting:** Monotonic logical clocks (`currentEpoch`, `configEpoch`) order topology changes. When a master enters `FAIL`, replicas bump `currentEpoch` and broadcast `FAILOVER_AUTH_REQUEST`; voters cast at most one vote per epoch, favoring the highest replication offset.
4. **`MOVED` vs. `ASK` redirections:**

```text
  Client ──► GET user:42 (slot 1042) ──► Node A (doesn't own slot 1042)
     ▲                                        │
     │  -MOVED 1042 10.0.0.2:6379             │  (Permanent: Node B owns slot 1042;
     └────────────────────────────────────────┘   client updates its local slot table)

  Client ──► GET user:42 (slot 1042) ──► Node A (slot 1042 migrating to Node B, key already moved)
     ▲                                        │
     │  -ASK 1042 10.0.0.2:6379               │  (Temporary: client sends ASKING + GET to Node B
     └────────────────────────────────────────┘   once, without overwriting its slot table yet)
```

#### Why 1M+2R Needed Sentinel — And Why Legacy `MIGRATE` Stalls

In standard Redis Cluster, **only slot-holding masters vote**. With 1 master and 2 replicas, losing the master leaves 0 voters—so the two surviving replicas can never form a **quorum** (the strict majority of voting nodes required to approve a failover). That single rule forced single-shard teams to run 3 external Sentinel processes.

Meanwhile, classic Redis Cluster resharding (`CLUSTER SETSLOT MIGRATING/IMPORTING` + `MIGRATE`) moves keys one by one:
- **Per-key round trips & event-loop stalls** on large keys, taking tens of seconds even for 25 MB.
- **Broken multi-key commands (`-TRYAGAIN`)** whenever a slot's keys are split across source and destination.
- **`ASK` redirect storms** for every migrated key until the slot completes.

Redis 8.4 introduced **Atomic Slot Migration (ASM)** (`CLUSTER MIGRATION IMPORT/CANCEL/STATUS`) to transfer entire slot ranges atomically: snapshot the migrating slots, stream live delta writes, briefly pause writes at handoff, and flip ownership cleanly with zero half-migrated slots.

---

### 2. Architecture: Zero-Sentinel HA & Stepped-CoW ASM

#### Zero-Sentinel 1M+2R High Availability (`src/cluster.rs`)

Start three Rudis nodes with `--cluster-enabled yes --cluster-replica-votes yes`, assign slots `0..16383` to `n0`, and point `n1` and `n2` at `n0` via `CLUSTER REPLICATE` (or `scripts/setup_ha.sh`). No Sentinel daemon runs anywhere, yet the three nodes form a self-healing, Sentinel-API-compatible HA group (`SENTINEL MASTERS`, `SENTINEL REPLICAS`, `SENTINEL GET-MASTER-ADDR-BY-NAME`, `+switch-master` Pub/Sub, and HTTP `/readyz/master`).

The entire mechanism hinges on one predicate (`ClusterHub::replicas_vote`, Rudis's cluster-state check in `src/cluster.rs`):

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

When `cluster-replica-votes` is enabled **and fewer than 3 masters serve slots**, every node (master and replicas) votes, yielding a majority quorum of `3 / 2 + 1 = 2`. The moment you scale out to 3+ masters, `replicas_vote` automatically switches off and Rudis reverts to standard master-only Redis Cluster voting with zero config changes.

#### Millisecond-by-Millisecond `SIGKILL` Failover & Split-Brain Fencing

```text
  t=0.00 s       t≈2.00 s           t≈2.50–3.20 s         t≈3.29 s             t≈3.38 s
  ────────       ────────           ─────────────         ────────             ────────
  n0 SIGKILL     n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 publishes
  TCP repl cut   pfail+me >= 2 ──►  offset-ranked vote    claims 0..16383      +switch-master
  PONG stops     FAIL <n0_id>       n1 wins (votes >= 2)  /readyz/master=200   Sentinel SDKs cut over
```

1. **`t = 0.00 s`:** `n0` is killed with `SIGKILL`; `n1` and `n2` lose replication TCP and gossip `PONG`s.
2. **`t ≈ 2.00 s`:** Past `cluster-node-timeout` (`2000 ms`), `n1` and `n2` mark `n0` `PFAIL`, reach quorum (`pfail_reports + me >= 2`), and broadcast `FAIL <n0_id>`.
3. **`t ≈ 2.50–3.20 s`:** Replicas bump `current_epoch` and run an offset-ranked election; the most up-to-date replica wins `votes >= 2`.
4. **`t ≈ 3.29 s`:** The winner (`n1`) promotes itself to master (`repl.make_master()`), claims slots `0..16383`, broadcasts `FAILOVER_ANNOUNCE`, flips the HTTP readiness probe `/readyz/master` from `503` → `200`, and updates `SENTINEL GET-MASTER-ADDR-BY-NAME`.
5. **`t ≈ 3.38 s`:** Shard 0's 100 ms loop drains queued failover events and publishes `+switch-master`, cutting over Sentinel SDKs immediately.
6. **Automatic rejoin (`0.16–0.53 s`):** When `n0` returns, it observes `n1`'s higher `config_epoch`, automatically demotes itself to follow `n1`, and flips `/readyz/replica` to `200`.

**Minority-partition fencing (`update_cluster_state`, Rudis's cluster-health evaluator):** A **split-brain**—a network partition that isolates a live master while the majority promotes a new one—is far more dangerous than `SIGKILL`. Whenever a slot-serving master observes `reachable_voters < total_voters / 2 + 1` (`1 < 2` in 1M+2R), it immediately marks the cluster down, rejects all writes with `-CLUSTERDOWN`, and flips `/readyz/master` to `503`. When the partition heals, it remains fenced for `rejoin_delay = node_timeout.clamp(500, 5000)` ms so it learns the new master's epoch and demotes cleanly before accepting commands.

#### Forkless Stepped-CoW Atomic Slot Migration

Because Rudis never calls `fork()`, ASM reuses the userspace key-level CoW snapshot engine (`AofImage`) from [Part 4](04-persistence-replication-and-zero-downtime-migration.md):

```text
  Source Node (N Shards)                                  Destination Node
  ──────────────────────                                  ────────────────
  1. Stepped CoW Snapshot (250 µs / 128 KiB slices,
     interleaved with normal client commands) ─────────►  Bulk RESTORE stream
     [64 MiB backpressure cap prevents source OOM]        (yields every 32 applied cmds)
  2. Live write to not-yet-dumped key:
     dump pre-image first + append write to delta buf ──► Ordered delta stream
  3. Brief write pause at tail (0 fsync in window!) ────► Atomic slot handoff
                                                          (0 torn multi-key ops!)
```

---

### 3. Bottlenecks & Optimizations

#### From 2.40 s Stalls to <0.50 s via Stepped CoW

Our very first ASM prototype serialized all migrating slots in one synchronous pass. It was atomic, but on **100K × 1 KB** keys it stalled `PING` on the source shard for **2.40 s** (~5 s/GB). Rewriting ASM on top of stepped userspace CoW (`AofImage`) dropped the worst `PING` latency below **0.50 s** (even in debug builds) while preserving exact-once concurrent `INCR`s.

#### Removing Two Hidden Bottlenecks in Live Autoscaling (`3M → 4M → 3M`)

When we ran our first 3-way online autoscaling benchmark (`scripts/benchmark_autoscaling.py`), Rudis already beat Valkey by ~93× on Scale-Out (`0.27 s` vs. `25.2 s`), yet profiling revealed two clear latency bottlenecks:

1. **Coarse snapshot slices (`1 ms / 1 MB`):** The per-shard snapshot step (`migration_image_step` in `src/shard.rs`) held the `io_uring` loop for up to `1 ms` / `1 MB` per step, pushing foreground client p99 to `8.87–12.6 ms`.
2. **Synchronous `fsync()` inside the write-pause window:** Both `take_slots()` on the destination (which claims the migrated slots) and `DONE` on the source invoked synchronous `save_config()`—two `sync_all()` disk flushes burning **40–50 ms** right while client writes were paused!

The fix across `src/shard.rs`, `src/asm.rs`, and `src/cluster.rs`:
- **Fine-grained ASM pacing:** Reduced each snapshot step's budget to **`250 µs` / `128 KiB`** (`ASM_SAVE_STEP` / `ASM_IMAGE_PIECE_BYTES`, 4× finer cooperative yielding on sender and receiver, yielding every 32 applied commands on the destination).
- **Coalescing async persistence (`save_config_async()`):** `take_slots()` and `DONE` unpause client writes immediately and hand off `nodes.conf` persistence to a single coalescing background worker—**zero `fsync()` on the `io_uring` thread**.
- **Low-latency handoff & 3-way Scale-In:** `8 × yield_now()` spin-yield before `100 µs` sleep in the handoff drain loop, plus 3-way concurrent Scale-In drain (`M3 → M0/M1/M2`).

Scale-Out dropped from `0.27 s` (`90.2 MB/s`, max `33.4 ms`) to **`0.24 s` (`103 MB/s`, max `24.0 ms`)**, and Scale-In cut in half from `0.51 s` (`48.0 MB/s`, max `38.9 ms`) to **`0.23 s` (`108 MB/s`, max `18.5 ms`)**.

---

### 4. Deep Engineering Lessons

#### Lesson 1: Crash-Safe `nodes.conf` Persistence Without Stalling `io_uring`

`nodes.conf` stores a node's durable cluster identity (`currentEpoch`, `configEpoch`, node IDs, replica links, and owned slot bitmaps). Our durability audit caught a subtle power-loss hazard in `src/cluster.rs`: writing `nodes.conf` via `std::fs::write(&tmp)` followed immediately by `std::fs::rename(&tmp, &path)` without `file.sync_all()` or parent-directory `fsync`. On `ext4` and `xfs` with delayed allocation, a power cut right after `rename` can persist the directory entry before data blocks reach disk, leaving a **0-byte `nodes.conf`** on reboot.

Replacing it with the crash-safe sequence—`write tmp → file.sync_all() → rename → sync_parent_dir()`—closed the power-loss hole, *but* calling that sequence synchronously inside `take_slots()` and `DONE` immediately injected 40–50 ms disk-flush stalls into ASM's write-pause window. The complete architectural answer is both halves together: **full `sync_all() + sync_parent_dir()` durability, decoupled onto a single coalescing background thread (`save_config_async()`)** so crash consistency never stalls the `io_uring` reactor.

#### Lesson 2: Cooperative Pacing & Backpressure in Stepped CoW Migration

Even without `fork()`, a userspace snapshot iterator can still starve foreground clients or OOM the source node if left unpaced. Two invariants keep ASM predictable under load:
- **Sub-millisecond cooperative slices (`250 µs / 128 KiB`):** Bounding both CPU time and bytes per step ensures normal `GET`/`SET` coroutines share the `io_uring` event loop fairly, cutting max handoff spikes by up to 52%.
- **Hard 64 MiB sender backpressure cap:** The snapshot pipeline never buffers more than `64 MiB` ahead of destination acknowledgments, so a slow network link or overloaded destination can never exhaust source RAM.

---

### 5. Benchmarks & Trade-Offs

#### Zero-Sentinel 1M+2R HA Chaos (`scripts/soak_ha.py`)

Three consecutive `SIGKILL` master kills (`cluster-node-timeout 2000`) under continuous `WAIT 1` committed writes:

```text
[Round 1] killed n0 -> elected n1 | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1 -> elected n2 | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2 -> elected n1 | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42 s max=3.54 s
```

#### 3-Way Live Cluster Autoscaling (`3M → 4M → 3M`, Historical: Dragonfly v1.39 & Valkey 8.1.9)

Measured on a **32-physical-core Linux VM** (masters pinned to cores `[8-15]`, replicas `[16-23]` in HA mode, clients `[0-7]`; dataset `100K × 1 KB` keys, migrating **4,096 slots / 24.9K keys / 24.4 MB** under continuous 50:50 `SET`/`GET` traffic; full report in [`docs/benchmarks/autoscaling.md`](../benchmarks/autoscaling.md)). All four runs completed with **0 missing keys** and **0 errors**.

##### Scale-Out (`3M → 4M`, 4,096 slots / 24.4 MB)

| Engine | Duration (s) | Bandwidth (MB/s) | Retention (%) | P99 (ms) | Max Spike (ms) | Gain vs. Valkey |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9 (`MIGRATE`) | 25.2 | 1.0 | 56.7 | 15.4 | 31.0 | 1.00× |
| Dragonfly v1.39 (`DFLYCLUSTER`) | 0.87 | 28.1 | **86.8** | **3.99** | 53.2 | 29.0× |
| Rudis 0.1.0 (Before) | 0.27 | 90.2 | 76.2 | 8.87 | 33.4 | 93.3× |
| **Rudis 0.1.0 (After)** | **0.24** | **103** | 79.7 | 8.05 | **24.0** | **107×** |

##### Scale-In (`4M → 3M`, 4,096 slots / 24.4 MB) & 4M Steady State

| Engine | Duration (s) | Bandwidth (MB/s) | Retention (%) | P99 (ms) | Max Spike (ms) | 4M Steady (ops/s) | Gain vs. Valkey |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9 (`MIGRATE`) | 80.9 | 0.3 | 62.0 | 13.8 | 32.7 | 965K | 1.00× |
| Dragonfly v1.39 (`DFLYCLUSTER`) | 0.31 | 79.5 | 83.3 | **4.16** | 55.6 | 388K | 261× |
| Rudis 0.1.0 (Before) | 0.51 | 48.0 | 74.8 | 12.6 | 38.9 | 1.01M | 159× |
| **Rudis 0.1.0 (After)** | **0.23** | **108** | **83.4** | 8.18 | **18.5** | **981K** | **360×** |

- **vs. Dragonfly v1.39:** **3.66×** faster Scale-Out (`0.24 s` vs. `0.87 s`), **1.36×** faster Scale-In (`0.23 s` vs. `0.31 s`), **2.53×** higher 4M steady-state cluster throughput, and **2.22×–3.00×** lower max latency spikes.
- **vs. Valkey 8.1.9:** **107×** faster Scale-Out and **360×** faster Scale-In, with **+23.0 pp** higher retention and **−47.6%** lower p99 latency.
- **Honest trade-off:** Dragonfly sustains lower steady p99 during migration (`3.99–4.16 ms` vs. `8.05–8.18 ms`) by pacing slower (`28.1 MB/s` vs. `103 MB/s`), whereas Rudis completes migration **3.66×** sooner with far lower worst-case handoff spikes (`24.0 ms` vs. `53.2 ms`).

#### Production HA & Multi-Core Autoscaling

| Topology (`4,096` slots / `24.4 MB`) | Phase | Duration (s) | Bandwidth (MB/s) | P99 (ms) | Steady (ops/s) | Missing Keys |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **HA (`3M+3R ↔ 4M+4R`)** | Scale-Out | **0.35** | 69.1 | 6.41 | 1.10M | 0 |
| **HA (`3M+3R ↔ 4M+4R`)** | Scale-In | **0.25** | 98.1 | —\* | 1.10M | 0 |
| **Multi-Core (`3M×4T ↔ 4M×4T`)** | Scale-Out | **0.17** | 147 | 7.51 | 1.64M | 0 |
| **Multi-Core (`3M×4T ↔ 4M×4T`)** | Scale-In | **0.16** | 153 | 6.40 | 1.64M | 0 |

> \* HA Scale-Out retained **82.0%** foreground throughput; HA Scale-In max spike was **26.0 ms**; Multi-Core (`12 → 16` cores) migrated at **150K–156K keys/s**; 0 missing keys verified across both masters and replicas.

#### Reproduce Yourself

```bash
cargo build --release
## 3-way live autoscaling benchmark (Rudis vs. Dragonfly vs. Valkey)
python3 scripts/benchmark_autoscaling.py
## Zero-Sentinel 1M+2R HA chaos test (3 rounds SIGKILL + WAIT 1 verification)
python3 scripts/soak_ha.py
```

---

*Previous: [Part 4: Forkless Persistence, Dual-Channel Replication, and Zero-Downtime Migration](04-persistence-replication-and-zero-downtime-migration.md) | Next: [Part 6: Taming Skew, 1.19M tx/s Striped Transactions, and Per-Core Lock-Free Lua](06-taming-skew-transactions-and-lua-sandbox.md) | [Series Index](README.md)*

---

## Part 6: Taming Skew, 1.19M tx/s Striped Transactions, and Per-Core Lock-Free Lua

*Part 6 of [How Rudis Works Internally](README.md).*

Every thread-per-core database looks effortless on a uniform random key distribution: partition keys across $N$ cores, eliminate global locks, and watch throughput scale linearly. Real production workloads are rarely uniform. They stress shared-nothing architectures along four predictable axes:

1. **Hot-Slot Skew (`{tenant_a}:*`):** In Redis Cluster, a `{hash_tag}` pins keys to one of 16,384 hash slots; one popular tag funnels 100K keys onto 1 core while the other 7 sit idle—spiking tail latency for every "noisy neighbor" slot sharing that core.
2. **Single Hot Keys (`config:global`):** One string key absorbs 50%+ of all `GET` traffic; 7 out of 8 connections pay cross-core mailbox hops on every read.
3. **Cross-Shard Atomic Lua & `MULTI/EXEC`:** Keys live on different cores, yet scripts and transactions must execute strictly atomically without deadlocks or **2PL (Two-Phase Locking) lock convoys**—pile-ups where transactions hold one lock while waiting on another, serializing work across cores.
4. **Mixed 80% `MGET` / 20% `MSET` Pipelines:** A global optimistic write epoch shines on 100% `MGET` or 100% `MSET`, then collapses the moment reads and writes run concurrently.

This sixth part of the series traces how Rudis solves all four without sacrificing **linearizability** (every read seeing the most recently completed write in one global order) or single-shard speed:

1. **Background:** Why naive thread-per-core stalls under skew and cross-shard atomicity.
2. **Architecture:** Per-core lock-free **Lua VMs** (embedded Lua virtual machines that run user `EVAL` scripts atomically inside the database) & sandbox hardening, `ShardTxLock` + no-convoy **VLL** (Very Lightweight Locking, an ordered lightweight transaction-locking protocol), 2-tier auto hot-slot sub-sharding, coherent hot-key shadow cache, and key-striped **seqlocks** (sequence locks where readers verify a version counter before and after reading) + pipelined VLL `MULTI/EXEC`.
3. **Bottlenecks & Optimizations:** Lifting cross-shard Lua **+7.00×** (`89.0K ops/s`), mixed `MGET`/`MSET` **+7.40×** (`377K ops/s`), and pipelined `MULTI/EXEC` to **`1.19M tx/s`** (**4.61×** Dragonfly).
4. **Deep Engineering Lessons:** Root-causing a 100%-reproducible pipelined cross-shard `MSET` **torn-read** bug (where a reader sees half of an atomic multi-key write) before promotion, plus guarding parallel `EXEC` ACLs and multi-threaded Cluster fast paths.
5. **Benchmarks:** Consolidated 8-core comparisons against Valkey 8.1.9 and Dragonfly v1.39, with honest trade-offs.

---

### 1. Background: Four Failure Modes of Shared-Nothing Engines

In a single-threaded engine like Redis or Valkey, cross-key atomicity is trivial—everything runs on one thread—at the cost of hitting a single-core CPU ceiling. A thread-per-core engine unlocks linear multi-core scaling, but introduces four structural hazards:

- **Lock convoys on multi-shard transactions:** With $N = 8$ shards and 2 shard locks per cross-shard script, Little's Law bounds concurrency to $\text{Throughput} \le N / (2 \times T_{\text{hold}})$. Every microsecond spent holding `s0` while waiting for `s1`—or waiting on `eventfd` + `io_uring_enter` wakeups—slashes peak throughput.
- **Hash-tag hot slots:** In Cluster mode, `{hot}:user_1 .. {hot}:user_100000` all map to one CRC16 slot (`6093`), saturating 1 core on CPU-heavy Lua while starving neighboring slots on that core.
- **Single-key fan-in:** Even with pipeline squashing, 100% reads on `hotkey:1` still bounce 7/8 of connections across core mailboxes.
- **Global epoch false conflicts:** Under 80% `MGET` / 20% `MSET` over 50K keys, a 10-key `MGET` and 10-key `MSET` overlap only **0.2%** of the time—yet a single global write-epoch counter (`XSHARD_EPOCH`) forces *every* `MGET` to fail its optimistic check and fall back to exclusive locks.

---

### 2. Architecture: Per-Core Lua, Lock-Free VLL, Skew Defenses, and Striped Transactions

#### Per-Core Lock-Free Lua VMs & Sandbox Hardening (`src/scripting.rs`)

| Design Axis | Redis / Valkey | Dragonfly | Rudis (`src/scripting.rs`) |
| :--- | :--- | :--- | :--- |
| **Lua VM Ownership** | 1 global Lua 5.1 VM on the main thread | Per-shard VMs; multi-shard takes a global coordinator barrier | **1 private Lua 5.4 VM per shard core** (with Lua 5.1 compatibility shims; no global VM lock) |
| **Single-Shard `EVAL`** | Serializes behind every other command | Local on owning shard | **100% local on owning core**, scaling linearly across cores |
| **Multi-Shard `EVAL`** | Trivially atomic (1 thread) | Global hop / barrier across shards | **No-convoy VLL** (`ShardTxLock` / `KeyTxLocksGuard`, **89.0K ops/s**) |
| **Sandbox Hardening** | Basic `os`/`io` removal | Basic sandbox | Strict sandbox: strips `os`/`io`/`debug`/`dofile`/`loadfile`, enforces instruction & memory ceilings, isolates panics |

When all declared `KEYS[1..n]` map to one shard (the 99% case with `{hash_tag}`), Rudis runs directly against `LocalDb` with zero cross-core hops. Like Redis 7+, Rudis replicates the **deterministic write effects** of Lua scripts wrapped in a single `MULTI ... EXEC` block rather than re-executing script bodies on replicas.

#### Lock-Free `ShardTxLock` & No-Convoy 2-Shard Try-Lock (`src/router.rs`)

```text
Client on shard c  ──(if c ∈ {s0, s1}: 0 hop!)──► Coordinator (uniform across 0..7)
                                                        │
                     1. Try-lock s0 (~5 ns AtomicBool)  │  No mailbox wakeup!
                     2. Try-lock s1 (~5 ns AtomicBool)  │  If s1 busy: release s0,
                                                        │  await s1, retry s0!
                     3. Run Lua locally; remote redis.call via ScriptExec (8,192-iter spin)
                     4. Release s1, s0 (~5 ns AtomicBool, FIFO direct handoff)
```

- **~5 ns uncontended fast path (`ShardTxLock`, Rudis's per-shard transaction lock):** An `AtomicBool` fast path with a lock-free atomic handoff into a cancel-safe FIFO waiter queue only when contended—zero heap allocations and zero `io_uring` wakeups.
- **No-convoy 2-shard try-lock:** If `s0` succeeds and `s1` is busy, Rudis immediately **releases `s0`**, awaits `s1`, and retries `s0`. After 4 retries it falls back to strict ascending order (`s0 < s1 < ...`), guaranteeing zero deadlocks and zero starvation.
- **Uniform 8-core coordinator placement:** If the client's shard is in the transaction's shard set, it coordinates locally (zero cross-shard hop); otherwise `(s0 + s_last) % len` distributes coordination evenly across all cores.

#### 2-Tier Auto Hot-Slot Sub-Sharding & Intra-Node Rebalancing

Reusing `Router::slot_owners` (the 16,384-entry slot-to-shard routing table synchronized across cores), scatter-gather `MGET`/`MSET`, and no-convoy VLL Lua, Rudis handles hot slots inside one node with zero client or Cluster topology changes:

```text
Normal Slot (99.9%)   : slot_owners[s] = shard_id        ──► 1 core, zero overhead
Tier 2 (Noisy Neigh.) : rebalance_slot_intra_node(s, id) ──► atomic key move to idle core
Tier 1 (Hot Slot)     : slot_owners[s] = SUBSHARDED_SLOT ──► full-key hash across ALL 8 cores!
                                                             (same-slot Lua stays atomic via VLL;
                                                              different-slot still returns -CROSSSLOT)
```

- **Zero-contention sampling:** Thread-local `[u64; 16384]` counters flush top slots every 100 ms.
- **Tier 1 (Auto Hot-Slot Sub-Sharding):** When a concrete slot exceeds `50.0K ops/s` and `≥50%` of its core's traffic, Shard 0 acquires `ShardTxLock`, drains its entries (preserving RDB encoding and millisecond TTLs), fans them across all cores by hashing the full raw key (ignoring `{...}`), and atomically marks the slot sub-sharded (`SUBSHARDED_SLOT`).
- **Tier 2 (Noisy-Neighbor Rebalancer):** When `max_shard >= 1.5 × avg_shard` (`≥10.0K ops/s`), Shard 0 moves the hottest concrete slot off the busiest core to the least-loaded core. Controlled via `CONFIG GET/SET hot-slot-rebalance yes|no` (default `yes`).

#### Per-Shard Coherent Hot-Key Shadow Cache (`src/hot_cache.rs`)

For single hot keys (`hotkey:1`), Rudis maintains a 64-bucket coherent shadow cache (`CONFIG GET/SET hot-key-cache yes|no`, default `yes`):

- **Zero cold-path overhead:** A global atomic flag (`HOT_KEY_CACHE_ANY`) starts `false` (~0.3 ns relaxed load on cold workloads).
- **1/64 remote-`GET` sampling:** After 16 sampled hits (~1,024 remote reads), the key is promoted with a pre-encoded RESP bulk string (`$N\r\n<val>\r\n`).
- **Zero-lock L1 reads + linearizable coherence:** Each shard reads from a 64-slot thread-local L1 array validated against the bucket's atomic version epoch. `SET` updates the cached string in place and bumps the epoch before returning `+OK`; `DEL`/`INCR`/`EXPIRE`/`FLUSH`/eviction clear the bucket first. A stale-promotion guard aborts promotion if any write intervenes, and keys with an active TTL are never promoted.

#### Striped Key Seqlocks & Pipelined VLL Transactions (`src/connection/tx.rs`)

- **Key-striped epoch seqlocks (`KEY_STRIPES`):** Originally 1,024 stripes (later widened to **65,536 stripes**, 512 KiB, to eliminate birthday-paradox hash collisions), each packing an active-writer count in the top 16 bits and a monotonic write epoch in the low 48 bits. Disjoint `MGET`s and `MSET`s run 100% lock-free in parallel across all cores.
- **1,024-stripe key-level VLL locks (`KeyTxLocksGuard`) + pipelined transaction squashing (`try_execute_tx_pipeline_squashed`):** Per-shard cache-padded atomic counters eliminate 8-shard convoy contention, while clean pipelines of `≥2` `[MULTI, <GET/SET/INCRBY>, EXEC]` transactions acquire the union of key-stripe locks once in ascending order and dispatch all `K` transactions in **one single cross-shard RTT** (preserving per-shard FIFO read-your-own-write order).

---

### 3. Bottlenecks & Optimizations

1. **Cross-shard atomic Lua (`12.7K` → `89.0K ops/s`, `+7.00×`):** A 4-second `perf` capture on our Shard-0 coordinator showed only 2.0/8 cores active and ~45 µs `eventfd` lock/unlock wakeups. Moving through distributed VLL (`46.2K`) → lock-free `ShardTxLock` + uniform coordinator (`55.6K`) → no-convoy 2-shard try-lock reached **`89.0K ops/s`**, beating Dragonfly v1.39 (`82.4K ops/s`) by **+8.0%** while keeping single-shard Lua untouched at **`354K–378K ops/s`** (**2.19×–2.38×** Dragonfly).
2. **Mixed 80% `MGET` / 20% `MSET` (`50.9K` → `377K ops/s`, `+7.40×`):** The pipeline squasher (`src/connection/squash.rs`) previously disabled batching on 83.2% of mixed P=8 batches, while the global `XSHARD_EPOCH` forced nearly every `MGET` into 20 µs retry sleeps. Adding key-striped seqlocks + mixed-pipeline folding cut p50 latency from `4.77 ms` → **`0.50 ms`** and lifted throughput to **`377K ops/s`** (**1.73×** Valkey 8.1.9, **1.56×** Dragonfly v1.39).
3. **Pipelined cross-shard `MULTI/EXEC` (`1.19M tx/s`, `4.61×` Dragonfly):** `perf` on pipelined `MULTI/EXEC` (`P=4`, `P=16`) revealed **60% CPU idle waiting in the `io_uring` event loop** because each transaction awaited its own cross-shard RTT sequentially. Adding pipelined transaction squashing (`try_execute_tx_pipeline_squashed`) and fixing the parallel-execution gate (`can_parallel`) to bail only when memory is actually over `maxmemory` lifted `32c, P=4` to **`696K tx/s`** (**3.22×** Dragonfly) and `32c, P=16` to **`1.19M tx/s`** (**4.61×** Dragonfly).

---

### 4. Deep Engineering Lessons

#### Lesson 1: Catching a 100%-Reproducible Pipelined `MSET` Torn-Read Bug Before Promotion

Running our full cross-shard atomicity E2E gate before nightly promotion caught a severe concurrency bug that never appeared in single-command tests:

- **Root cause:** Single-command `MSET` went through `router.mset_atomic()` (protected by `XShardKeyWriteGuard`, the key-stripe seqlock writer guard), whereas pipelined `[MSET, PING]` hit the write fast path in `src/connection/squash.rs` **without acquiring that guard**. Under concurrent `MGET`s, that omission produced **40%–99% torn reads** (`~6,000 / 13,000` reads observing half-applied `MSET`s).
- **Fix:** Kept 1-RTT `MSET` pipeline folding while holding per-batch write guards (`XShardKeyWriteGuard`) until remote shard batches finish flushing, added stripe-overlap checks against in-flight `MGET` snapshots, widened `KEY_STRIPES` from 1,024 to **65,536 stripes** (512 KiB) to eliminate birthday-paradox false conflicts, and sharded the lock-free writer counter per core.
- **Outcome:** Torn reads dropped from `~6,000 / 13,000` to **`0 / 13,000` (100% pass)** for both `MSET` and `EXEC`, with zero throughput regression.

#### Lesson 2: Fast Paths Must Preserve Every Slow-Path Security & Routing Invariant

Two other pre-release catches reinforced the exact same engineering rule:
- **Parallel `EXEC` ACL bypass (`src/connection/tx.rs`):** Our security audit caught that the parallel transaction fast path (`can_parallel`) could bypass custom ACL restrictions on the `default` user; gating it on a relaxed `HAS_CUSTOM_ACL` check closed the bypass with zero overhead on default configs.
- **Multi-threaded Cluster fast-path routing (`88a413d`):** While building `scripts/benchmark_hot_slot.py`, our baseline immediately caught `GET`/`SET`/`INCREX` and `squash.rs` calling standalone hash-based shard routing instead of the cluster-aware `router.target_shard(key)` in single-port Cluster mode—causing 7/8 of connections to miss keys written on other cores. Every fast path must go through the exact same routing and security gates as the slow path.

---

### 5. Benchmarks & Trade-Offs

All benchmarks below were measured on a **32-physical-core Linux VM** (8 dedicated server cores `[8-15]`, 8 client cores `[0-7]`) as a historical comparison against **Valkey 8.1.9** (`--io-threads 8`) and **Dragonfly v1.39** (`--proactor_threads=8`). Below, `32c, P=16` means 32 concurrent client connections with a pipeline depth of 16 commands per batch.

#### Pipelined Cross-Shard `MULTI/EXEC` Transactions (2 Disjoint Keys/tx, 8 Cores)

| Concurrency / Pipeline | Dragonfly v1.39 (tx/s) | **Rudis 0.1.0 (tx/s)** | Gain vs. Dragonfly |
| :--- | ---: | ---: | ---: |
| `1c, P=1` | 4.90K | **9.20K** | **1.88×** |
| `8c, P=1` | 50.0K | **124K** | **2.48×** |
| `32c, P=4` | 216K | **696K** | **3.22×** |
| `32c, P=16` | 258K | **1.19M** | **4.61×** |

#### Cross-Shard Atomic Lua Progression (P=8, 2-Key `DECR+INCR`, 87.5% Cross-Shard, 8 Cores)

| Stage / Engine | Throughput (ops/s) | Gain vs. Baseline |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask coordinator | 12.7K | 1.00× |
| Rudis — Distributed VLL (mailbox lock) | 46.2K | 3.63× |
| Rudis — Lock-free `ShardTxLock` + uniform coordinator | 55.6K | 4.37× |
| **Rudis — No-convoy 2-shard try-lock (final)** | **89.0K** | **7.00×** |
| Dragonfly v1.39 (8 cores) | 82.4K | — |
| Valkey 8.1.9 (single-threaded engine) | 280K | — |

> Final Rudis beats 8-core Dragonfly v1.39 by **+8.0%** on arbitrary 2-key cross-shard Lua.

#### Skew & Mixed-Pipeline Summary (8 Physical Cores)

Here `HOT-GET` reads keys pinned to one `{hot}` hash slot; `NOISY-NEIGHBOR` measures tail latency on an unrelated slot sharing that same core; and `HOT-LUA-1K` / `HOT-LUA-2K` run 1-key / 2-key atomic Lua scripts against the hot slot.

##### Throughput (ops/s)

| Workload | Rudis Baseline (ops/s) | **Rudis 0.1.0 (ops/s)** | Valkey 8.1.9 (ops/s) | Dragonfly v1.39 (ops/s) | Gain vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Hot-slot `GET` (`HOT-GET`, P16) | 4.10M | **3.87M** | 1.03M | 1.30M | **2.97×** |
| Hot-slot 1-key Lua (`HOT-LUA-1K`, P8) | 77.1K | **371K** | 327K | 223K | **1.67×** |
| Hot-slot 2-key Lua (`HOT-LUA-2K`, P8) | 64.4K | **86.5K** | 244K | 164K | 0.53× |
| Single hot key `100% GET` (P16) | 3.29M | **4.17M** | 1.06M | 911K | **4.58×** |
| Single hot key `95:5 GET:SET` (P16) | 3.34M | **4.01M** | 1.04M | 903K | **4.44×** |
| Mixed 80/20 `MGET`/`MSET` (P8) | 50.9K | **377K** | 218K | 241K | **1.56×** |

##### Latency (ms)

| Workload (Metric) | Rudis Baseline (ms) | **Rudis 0.1.0 (ms)** | Valkey 8.1.9 (ms) | Dragonfly v1.39 (ms) | Improvement vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Hot-slot `GET` (P99, P16) | 0.49 | **0.54** | 1.71 | 4.80 | **8.9×** |
| Noisy-neighbor slot (P99, P1) | 0.37 | **0.22** | 0.95 | 3.12 | **14.2×** |
| Single hot key `100% GET` (P99, P16) | 1.74 | **0.46** | 1.59 | 5.02 | **11×** |
| Single hot key `95:5 GET:SET` (P99, P16) | 1.71 | **0.55** | 1.63 | 5.12 | **9.3×** |
| Mixed 80/20 `MGET`/`MSET` (P50, P8) | 4.77 | **0.50** | 1.14 | 0.97 | **1.94×** |

- **Self-improvement vs. Rudis baseline:** `HOT-LUA-1K` jumped **+4.82×** (**+13.5%** vs. Valkey), `HOT-LUA-2K` rose **+34.3%** (strictly atomic across all 8 cores), `NOISY-NEIGHBOR` P99 dropped **−40.5%** (**4.3×** lower than Valkey), and mixed 80/20 `MGET`/`MSET` jumped **+7.40×** (**1.73×** Valkey).

#### Honest Trade-Offs

- **Single-threaded Valkey still leads on arbitrary 2-key cross-shard Lua** (`280K ops/s` vs. Rudis `89.0K ops/s` and Dragonfly `82.4K ops/s`) because a single thread pays zero inter-core lock or remote-exec coordination. Where possible, colocate related Lua keys with `{hash_tags}` to unlock Rudis's `354K–378K ops/s` single-shard fast path.
- **Hot-key shadow cache excludes TTL keys** so reads can never race past lazy expiration; hot keys with TTLs continue using the normal owner-shard path.

#### Reproduce Yourself

```bash
cargo build --release
## Hot-slot, single hot-key, cross-shard Lua & mixed MGET/MSET suite
python3 scripts/benchmark_hot_slot.py
## Cross-shard MSET & MULTI/EXEC torn-read E2E verification
cargo test --release --test e2e_transactions -- test_cross_shard_mget_sees_mset_and_exec_whole_e2e
```

---

*Previous: [Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling](05-cluster-ha-and-live-autoscaling.md) | Next: [Part 7: NVMe Tiering and AI KV-Cache](07-nvme-tiering-and-ai-kv-cache.md) | [Series Index](README.md)*

---

## Part 7: Beyond RAM — Per-Shard NVMe Tiered Storage and AI KV-Cache Offloading

*Part 7 of [How Rudis Works Internally](README.md).*

For most of Redis's history, workloads were predictable: millions of small keys (sessions, rate-limit counters, leaderboards) that fit comfortably inside DRAM. Modern AI inference infrastructure breaks that assumption. A cluster running **vLLM + LMCache** generates gigabytes of **1–4 MiB KV-cache tensor blocks** — the cached Key-Value attention tensors computed during LLM prompt processing, shared across workers so long prompts do not have to be recomputed — that rapidly exhaust GPU HBM and host DRAM. Meanwhile, large feature stores and session caches carry massive cold tails where keeping every byte pinned in RAM burns 10–20× more money than necessary.

Rudis solves this without asking operators to deploy a second storage system. By extending its shared-nothing, thread-per-core **`io_uring`** architecture (Linux's asynchronous I/O ring interface, which submits and completes disk operations without blocking the worker thread) straight down to NVMe SSDs (`src/tiering.rs`), each shard spills cold values asynchronously over **`O_DIRECT`** (a Linux file flag that bypasses the OS page cache so reads and writes go straight between user-space buffers and the SSD) without stalling hot DRAM traffic, without 4 KiB write amplification, and without promotion thrashing.

---

### 1. Background: Why DRAM Alone Fails — And Why OS Swap Is Worse

Look at the hardware economics of any modern cloud VM or bare-metal node: **DRAM costs roughly 10–20× more per gigabyte than enterprise NVMe SSDs**, and capacity per socket is tightly bounded. Meanwhile, a single Gen4 or Gen5 NVMe drive delivers **5–14 GB/s** of sequential bandwidth and hundreds of thousands of random IOPS at microsecond latency.

So why not let Linux swap cold pages to NVMe? Because **OS swap is catastrophic for a thread-per-core database**:

1. **Synchronous page-fault stalls:** Touching a swapped-out page blocks the entire OS thread inside the kernel until the SSD responds. In a thread-per-core engine, blocking one worker thread stalls *thousands* of unrelated hot-RAM connections multiplexed onto that same core.
2. **Page-cache double-accounting:** Spilling cold values through buffered file I/O instead of `O_DIRECT` lets Linux cache those "cold" blocks right back inside the OS page cache — silently consuming the very DRAM you tried to free.
3. **4 KiB write amplification:** `O_DIRECT` bypasses the page cache, but every read and write must be aligned to `PAGE_SIZE = 4,096` bytes. Writing a 400-byte cold value into its own 4 KiB disk block wastes 90% of SSD capacity and write endurance.

Rudis replaces OS swap with **application-managed, per-shard asynchronous `io_uring` NVMe tiering**.

---

### 2. Architecture: Per-Shard NVMe Tiering (`src/tiering.rs`)

When Rudis starts with `--maxmemory` and `--tier-path /mnt/nvme/rudis`, each shard opens its own private NVMe backing file and owns two thread-local components: a **`ShardTierManager`** (which manages spilled files, packing bins, and disk extents for that shard) and an **`OpManager`** (which tracks and deduplicates in-flight asynchronous disk operations). Just like the RAM path, there is no shared disk queue and no cross-core lock anywhere on the NVMe path.

```text
  Shard Worker (1 Physical Core, 1 Private io_uring Ring)
  ──────────────────────────────────────────────────────────────────────────
  Hot Key GET  ──► RudisFlatTable (RAM) ──► CompactStr ──► Reply immediately
                                                           (never waits on NVMe!)

  Cold Key GET ──► RudisFlatTable (RAM) ──► TieredPointer (offset, len)
                         │
                         ▼ OpManager::read_page_coalesced (single-flight 4 KiB dedup)
                   non-blocking io_uring SQE (O_DIRECT)
                         │
                         ▼ Private NVMe File
                     ├── SmallBins (4 KiB packed pages, <= 2 KiB values, "TIER" hdr)
                     └── Direct Extents (multi-page aligned, > 2 KiB / 1–4 MiB KV blocks)
                         │
                         ▼ io_uring CQE arrives (other connections never stalled)
                   RAM < 80%?  ──► Promote to RAM + Reply
                   RAM >= 80%? ──► streaming_reads: stream straight to socket (no promotion!)
```

#### 2.1 `SmallBins` vs. Direct Extents

Rudis splits cold records at `2,048` bytes (`SMALL_VALUE_LIMIT` in `src/tiering.rs`):

- **Small cold values (`<= 2 KiB`):** Accumulated into an in-memory 4 KiB staging buffer (**`ActiveBin`** inside the shard's `SmallBins` packer), framed with a 4-byte `TIER` magic header and flushed in a single aligned `O_DIRECT` write. Packing multiple small values per page preserves SSD space efficiency and amortizes IOPS.
- **Large cold values (`> 2 KiB`, such as 1–4 MiB KV-cache tensors):** Written directly as aligned multi-page extents with zero extra packing copy.

Once spilled, the key itself remains in RAM inside the shard's hash table (`RudisFlatTable`), while its 16-byte value slot (`RudisValue`) transitions from an in-memory string (`CompactStr`) to a compact disk pointer (`TieredPointer`, storing the file offset and byte length). Metadata commands (`EXISTS`, `TTL`, `EXPIRE`, `SCAN`) remain 100% pure RAM operations. Only a value read (`GET`) submits an asynchronous `O_DIRECT` read on the shard's `io_uring` ring while the core keeps serving hot DRAM traffic for every other connection. `DEL`/`UNLINK` marks dead extents for background hole-punching GC, and `BGSAVE` transparently hydrates tiered values into standard RDB records so backups stay portable.

#### 2.2 `OpManager`: Single-Flight Read Coalescing & Write Backpressure

When hundreds of concurrent clients request cold keys that happen to live inside the same 4 KiB `SmallBins` page (or the exact same cold key), naive async tiering fires duplicate `O_DIRECT` reads for the same page, burning IOPS and DMA buffers.

Each shard's `OpManager` (`src/tiering.rs`) solves both read storms and write floods:

- **Single-flight 4 KiB read coalescing (`read_page_coalesced`):** Maintains an in-flight map keyed by aligned page offset (`page_start`). Only the first coroutine submits the `io_uring` DMA read (`read_exact_at`); concurrent waiters subscribe to that page's waiter list and receive a reference-counted shared buffer (`Rc<Vec<u8>>`) the instant the single completion event (CQE) arrives — zero duplicate IOPS, zero duplicate DMA allocations.
- **In-flight stash backpressure (`pending_stash_bytes`):** Tracks total bytes currently queued to NVMe and engages backpressure once pending writes exceed `16 MiB` per shard, preventing background cooling from flooding the `io_uring` submission queue (SQ) or spiking DMA buffer memory.

#### 2.3 Two-Watermark Hysteresis & `streaming_reads`

Naive tiered stores suffer from **promotion thrashing**: when RAM sits at 99% of `maxmemory`, promoting one cold key on `GET` pushes RAM over 100% and immediately forces another key to spill — turning every read into a read+write storm.

Rudis decouples spilling from promotion with two watermarks:

1. **`offload_threshold_pct` (default `60%`):** Background cooling begins spilling cold values to NVMe proactively once global memory crosses 60%, keeping headroom ready before bursts hit.
2. **`upload_threshold_pct` (default `80%`):** Above 80% of `maxmemory`, cold `GET`s automatically switch to **`streaming_reads`** — reading the value from NVMe and streaming it straight to the client socket **without promoting it back into RAM**. Hot working sets stay pinned in DRAM and cold scans never trigger eviction storms.

#### 2.4 Zero-Copy Large-Value Sharing for 1–4 MiB vLLM / LMCache KV-Cache

In LLM serving, computing Key-Value (KV) attention tensors for long prompts ("prefill") is compute-bound. **LMCache** offloads prefix KV-cache chunks (**1–4 MiB** each) over standard Redis `SET`/`GET` so multiple vLLM workers share prefilled prompt states instead of recomputing attention.

Two Rudis design choices make 1–4 MiB payloads fast end-to-end:

1. **Zero-copy large values (`CompactStr::Shared(Box<Bytes>)`):** Values above the large-value sharing threshold (`SHARE_MIN`) are stored in reference-counted byte buffers rather than cloned on `GET`, `BGSAVE`, or replication, eliminating multi-megabyte `memcpy` spikes on the hot path.
2. **Direct aligned extents on NVMe:** When L2 DRAM fills up, 1–4 MiB KV-cache blocks spill cleanly to L3 NVMe as multi-page aligned extents without touching `SmallBins` packing.

---

### 3. Engineering Challenge: Lock-Free Global `maxmemory` Across Shards

In a shared-nothing engine, `maxmemory` is a *global* server ceiling, yet checking memory on every `SET` cannot afford cross-core RPCs. Worse, because an ingress core may allocate a request's `Bytes` buffer while the owning core frees it, an individual shard's net allocator delta can legitimately go **negative**.

Rudis solves this with a cache-line-padded array of per-shard atomic counters (`CachePadded<ShardRealMem>` in `src/tiering.rs`):

```rust
pub struct ShardRealMem {
    /// This shard thread's allocated minus freed bytes (`allocator::thread_net_bytes`).
    /// Can be negative when memory allocated on an ingress thread is freed here.
    pub net: AtomicI64,
    /// Bytes held allocated inside this shard's table but reusable right now
    /// (arena holes and slack); subtracted so an eviction or offload counts
    /// immediately without waiting for jemalloc page decay.
    pub slack: AtomicI64,
}
```

Each shard updates only its own 64-byte-aligned slot (zero false sharing) after write batches and periodic maintenance ticks. Summing `net - slack` across shards, adding an `unattributed` residual (recalibrated every `100 ms` against jemalloc's process-wide `stats.allocated`), and subtracting pending AOF buffer bytes (`aof_buffer_bytes`) gives every core an **O(1), lock-free, drift-free** view of global memory — and ensures that spilling a cold value to NVMe frees `maxmemory` headroom *immediately* without waiting for jemalloc's asynchronous dirty-page decay.

---

### 4. Deep Lessons & Trade-Offs

1. **Keep keys in RAM, spill only values.** Pinning keys and metadata in `RudisFlatTable` means `EXISTS`, `TTL`, `EXPIRE`, and `SCAN` never touch disk, and every cold `GET` knows the exact `(offset, len)` in a single RAM lookup. The trade-off is that NVMe tiering scales best when average value sizes exceed ~256 B; for billion-key metadata-only datasets with 8-byte values, key overhead still bounds RAM capacity.
2. **Coalescing and hysteresis matter as much as raw SSD bandwidth.** On a fast NVMe drive, raw sequential throughput is rarely the bottleneck — promotion thrashing and duplicate 4 KiB page reads are. `OpManager` read coalescing and the 60%/80% hysteresis gap keep tail latency flat under mixed `SET`/`GET` pressure.
3. **Subtracting allocator slack prevents false eviction storms.** Without tracking reusable arena holes (`slack`), jemalloc's lazy decay lags behind rapid spills, tricking the tiering engine into over-evicting hot keys.

---

### 5. Benchmarks & Reproduction

#### 5.1 NVMe Tiered Storage Under Memory Pressure: Rudis vs. Dragonfly `v2.1`

Measured on a 32-physical-core Linux VM with server threads pinned to **4 physical cores**, `1,024 MB` `maxmemory`, and **350K × 4 KB keys (`1.43 GB` dataset)** forcing continuous NVMe offload and tiered reads (`docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`):

| Workload (`350K × 4 KB`, 4 Cores) | Rudis Ops (K/s) | Dragonfly Ops (K/s) | Rudis BW (GB/s) | Dragonfly BW (GB/s) | Rudis P99 (ms) | Dragonfly P99 (ms) | Gain |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`SET` (Active NVMe Offload)** | **352** | 217 | **1.39** | 0.856 | — | — | **1.63×** |
| **`GET` (Tiered Read)** | **354** | 158 | **1.40** | 0.625 | **5.54** | 12.9 | **2.24×** |
| **`MIX 1:1` (`SET`/`GET`)** | **414** | 146 | **1.63** | 0.578 | **7.81** | 14.3 | **2.83×** |

Under mixed read/write memory pressure, Rudis sustains **`414K ops/s` (`2.83×` Dragonfly v2.1)** while cutting `GET` p99 latency by more than half (`5.54 ms` vs. `12.9 ms`).

#### 5.2 vLLM / LMCache KV-Cache Throughput

- **4 MiB `SET` bandwidth:** Rudis reaches **`5.26 GB/s`** vs. Valkey's **`5.03 GB/s` (`1.05×`)**.
- **1 MiB KV-cache benchmark (`examples/lmcache_bench/kv_cache_bench.py`, 8 client threads):** **`2.77 GB/s` `SET`** (p50 `1.80 ms`) and **`2.31 GB/s` `GET`** (p50 `2.39 ms`).

For production L2 (RAM) + L3 (NVMe) capacity sizing and Kubernetes deployment, see [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md).

#### Reproducing Locally

```bash
cargo build --release
## Start Rudis with 1 GB RAM cap + NVMe tiering
./target/release/rudis --threads 4 --maxmemory 1024mb --tier-path /mnt/nvme/rudis
## Run the zero-dependency 1 MiB vLLM/LMCache KV-cache benchmark
python3 examples/lmcache_bench/kv_cache_bench.py --host 127.0.0.1 --port 6379
```

---

## Part 8: Full-Text Search, HNSW Vector Graphs, Quantization, and the `perf` Optimization Journey

*Part 8 of [How Rudis Works Internally](README.md).*

Modern AI applications rarely need only key-value lookups. Agentic pipelines and RAG backends need **hybrid search** — combining exact metadata filters (`@model:{gpt4o}`, `@price:[10 50]`), keyword relevance (**BM25**, the standard probabilistic ranking formula for full-text search), and **sub-millisecond vector similarity (HNSW**, a multi-layer proximity graph for approximate nearest-neighbor search) — plus a **semantic cache** to intercept paraphrased prompts before paying an LLM round trip.

Rudis compiles both a full-text inverted index and an HNSW / **Product Quantization (PQ)** (a vector compression technique that replaces sub-vectors with compact 8-bit centroid codes) vector engine natively in Rust (`src/search.rs`, `src/vector.rs`) inside the same shared-nothing, thread-per-core binary. This part walks through the data structures from first principles, then traces the exact Linux `perf` optimization journey that took Rudis from trailing on baseline search benchmarks to beating Dragonfly across **all four query workloads** (`24.1K QPS` BM25, `20.3K QPS` Pure HNSW KNN-10 at **`99.2%` Recall@10** — the fraction of true top-10 nearest neighbors found compared to exact brute-force search), accelerating ingestion **`22.2×`**, and cutting memory footprint **`−69.2%`** (`90.7 MB` total **PSS**, or Proportional Set Size — actual physical RAM usage).

---

### 1. Background: Why Keyword-Only and Brute-Force Vector Scans Break Down

Scanning a million hashes with substring matching is $O(N)$ — far too slow for interactive search. Yet keyword search alone fails when two prompts mean the same thing with different words (*"reset my password"* vs. *"I forgot my login credentials"*). Converting text into dense **embedding vectors** (64 to 1,536 floats) turns semantic similarity into geometric distance (`COSINE`, `L2`, or `IP`), but exact brute-force KNN takes $O(N \cdot d)$ math per query — unusable at million-vector scale.

At the same time, bolting search onto a database as an external C module creates friction: FFI marshalling overhead, global mutexes that serialize writes across cores, and separate memory management. Here is how Rudis's native Rust engine compares to external RediSearch and Dragonfly Search:

| Design Axis | RediSearch (C Module) | Dragonfly Search | Rudis (`src/search.rs` + `src/vector.rs`) |
|---|---|---|---|
| **Integration** | External C module (`RM_*` API + global locks) | Native C++ per-shard index | **Native Rust**, compiled into core (zero FFI boundary) |
| **Index Partitioning** | Single global inverted + HNSW index | Shard-local inverted + HNSW, scatter-gather | **Shard-local** inverted + HNSW/Flat/PQ; parallel scatter-gather + top-K merge |
| **Vector Data Types** | `FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16` | `FLOAT32` | **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, `UINT8`** |
| **Memory Compression** | Raw float vectors | Raw float vectors | Built-in **Scalar Quantization (`INT8`) + Product Quantization (`PQVector`, 8×–32× RAM reduction)** |
| **LLM Semantic Cache** | External app wrapper | External | **First-class `SEMANTIC.*` command family** (`SemanticCache` with TTL & scope isolation) |

---

### 2. Architecture: Inverted Index, HNSW, Quantization & Semantic Cache

#### 2.1 Inverted Index & BM25 (`src/search.rs`)

At write time (`HSET` or `JSON.SET`), Rudis tokenizes `TEXT` fields and maintains a shard-local inverted index mapping `term -> sorted posting list of DocIds` with term frequencies and field weights. Queries rank matches using **BM25**:

- **Term Frequency (TF) with saturation:** Mentioning `"uring"` 5 times beats 1 time, but 500 times does not score 100× higher.
- **Inverse Document Frequency (IDF):** Rare terms (`"memfd_create"`) carry far more weight than common words (`"the"`).
- **Document length normalization (`dl / avgdl`):** A match in a 10-word title outranks a single mention buried in a 10,000-word essay.

`TAG` fields (exact categories like `@model:{gpt4o}`) build inverted tag sets and `NUMERIC` fields build sorted range maps so metadata filters narrow candidates before scoring.

#### 2.2 HNSW Proximity Graphs & Product Quantization (`src/vector.rs`)

**HNSW (Hierarchical Navigable Small World)** organizes vectors into a multi-layer proximity graph — an express highway system in high-dimensional space:

- **Upper layers** are sparse long-range links: search enters at the top and greedily hops straight into the right neighborhood.
- **Layer 0** contains every vector with dense local links: a bounded beam search finds top-$k$ neighbors in roughly $O(\log N)$ distance evaluations.
- Three knobs tune speed, recall, and RAM: **`M`** (max neighbors per node, default `16`), **`EF_CONSTRUCTION`** (build beam width, default `200`), and **`EF_RUNTIME`** (query beam width, default `10`).

**Why quantization is essential:** A single 1,536-dim `FLOAT32` embedding consumes `6,144 B` before graph edges — `61.4 GiB` for 10M vectors. Rudis supports three tiers of compression:

- **Half-precision (`FLOAT16` / `BFLOAT16`):** 2 bytes/dim (**2× smaller**), virtually lossless.
- **Scalar Quantization (`SQ8` / `INT8` / `UINT8`):** 1 byte/dim (**4× smaller**) with minimal recall impact.
- **Product Quantization (`PQ`, implemented via `ProductQuantizer` / `PQVector`):** Splits each high-dimensional vector into smaller sub-vectors and replaces each sub-vector with an 8-bit ID pointing to its nearest k-means cluster centroid (**8×–32× smaller**), scoring candidates via fast Asymmetric Distance Computation (ADC) lookup tables.

#### 2.3 Multi-Shard Scatter-Gather, Hybrid RRF & `SEMANTIC.*` Cache

Each shard owns its local inverted index and HNSW graph over its own keys — **zero global write locks** on `HSET` or `JSON.SET`. Queries (`FT.SEARCH`, hybrid BM25 + KNN via **Reciprocal Rank Fusion (`RRF`)** — merging keyword and vector rankings by summing `1 / (k + rank)` — or `SEMANTIC.*`) fan out in parallel across all shards, apply local `TAG`/`NUMERIC` pre-filters + HNSW KNN, and merge the per-shard top-$k$ heaps on the coordinator:

```text
  Client ──► FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"
                    │
                    ▼ Coordinating Shard (parallel fan-out)
        ┌───────────┼───────────┬───────────┐
        ▼           ▼           ▼           ▼
    [Shard 0]   [Shard 1]   [Shard 2]   [Shard 3]
    TAG filter  TAG filter  TAG filter  TAG filter
    + Local     + Local     + Local     + Local
    HNSW KNN    HNSW KNN    HNSW KNN    HNSW KNN
        │           │           │           │
        └───────────┴─────┬─────┴───────────┘
                          ▼
               Merge Per-Shard Top-K Heaps ──► Reply (p50 = 0.71 ms)
```

Running `examples/semantic_cache/semantic_cache.py` (503 indexed 64D vectors across 4 shards) delivers **`0.71 ms` p50** and **`1.77 ms` p99** end-to-end.

---

### 3. The `perf` Optimization Journey: From Trailing Baseline to Clean Sweep

To benchmark honestly, we built a **20,000-document** dataset (`doc:0..19999`) with a 6-word `TEXT` title, a 10-bucket `TAG` category (10% selectivity), and a **128D unit-normalized clustered `FLOAT32` embedding** (`M=16`, `EF_CONSTRUCTION=64`, `COSINE`), measuring Recall@10 against exact brute-force cosine similarity across 100 queries on 8 pinned physical cores (clients on 8 disjoint physical cores).

On the baseline run, Rudis achieved **`99.1%` Recall@10** (vs. Dragonfly's `72.9%`), but trailed heavily on throughput (`2.78K` vs. `15.5K QPS` on Pure HNSW KNN-10; `2.08K` vs. `16.2K QPS` on BM25), ingestion (`1.06K docs/s`), and RAM (`12.1K B/doc`).

Rather than guessing, we attached Linux `perf` on every cycle:

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

Using `-e task-clock:u` at `999 Hz` works unprivileged on cloud VMs with zero lost samples and points straight at the exact Rust symbols burning CPU.

#### Stage 1: Clearing Hidden O(N) Scans (`155710b`)

An initial audit exposed four algorithmic bottlenecks: vector search (`knn_search`) scanned all 20K per-document metadata records (`DocMeta`) on every query just to check whether any document had multiple vector chunks; tag filtering (`TagFilter`) lacked an inverted index and scanned all 20K docs linearly; BM25 scoring (`bm25_score`) recomputed `ln()` inside the inner posting loop; and hash document ingestion (`add_hash_document`) decoded binary 512-byte vectors via lossy UTF-8 into ~1.5 KB garbage strings while duplicating single-chunk vectors into a multi-vector map.

Fixing all four — tracking multi-chunk fields with an O(1) counter, adding an inverted tag index (`tag_index`), hoisting `idf` and inverse average document length out of the inner loop, using partial selection (`select_nth_unstable_by`), and removing the UTF-8 garbage and duplicate vector copies — jumped `KNN-10` **`3.35×`** (`2.78K → 9.32K QPS`), `TAG+KNN` **`5.53×`** (`1.22K → 6.74K QPS`), `BM25` **`3.58×`** (`2.08K → 7.47K QPS`), and cut RAM **`−29.7%`**.

#### Stage 2: HNSW Inner Loop — Precomputed `inv_norm` & `VisitedTable` (`74cd336`)

`perf` on Pure HNSW KNN-10 showed two symbols eating **60% of total CPU**:

1. **SIMD cosine distance (`cosine_distance_avx2`, `49.8%` CPU):** Naive cosine distance $1 - \frac{a \cdot b}{\|a\|\|b\|}$ computed **three** 128D dot products plus `sqrt` on every graph edge — even though stored node vector $b$ never changes after insert and query vector $a$ never changes during search. Precomputing each vector's inverse length (`inv_norm = 1.0 / ||v||`) once on each graph node (`HnswNode`) collapsed every edge check into **one AVX2 FMA (256-bit SIMD fused multiply-add) dot product**: `1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm` (zero `sqrt`, two-thirds fewer SIMD loads, zero `Cow` indirection).
2. **Visited-node `HashSet<usize>` in graph traversal (`search_layer`, `10.1%` CPU):** Every query allocated a fresh `HashSet` and ran cryptographic SipHash on dense integer node IDs `0..N`. Replacing it with a thread-local generation-stamped **`VisitedTable`** (a reusable `Vec<u32>` paired with a monotonic `epoch` counter) turned per-query reset into a single integer increment (`epoch += 1`) — zero heap allocation, zero `memset`, zero SipHash:

```rust
struct VisitedTable {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedTable {
    fn reset(&mut self, num_nodes: usize) {
        if self.marks.len() < num_nodes { self.marks.resize(num_nodes, 0); }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 { self.marks.fill(0); self.epoch = 1; }
    }

    #[inline]
    fn visit(&mut self, id: usize) -> bool {
        let slot = &mut self.marks[id];
        if *slot == self.epoch { return false; }
        *slot = self.epoch;
        true
    }
}
```

Result: `Pure HNSW KNN-10` reached **`4.1×–5.4×`** (`11.4K–15.1K QPS`, preserving **`99.1%` Recall@10**), `TAG+KNN` hit `7.70K QPS`, and RAM dropped to `8.48K B/doc`.

#### Stage 3: Full-Text BM25 — **`8.86×`** to **`18.5K QPS`** (`29246bf`)

`perf` on BM25 revealed **77% of CPU** concentrated in three places: query AST evaluation (`evaluate_ast`, `47.3%`) probing the `HashMap<u32, DocMeta>` metadata table on every posting just to read a `u32` document length; Rust's default `std::collections::HashMap` SipHash (`16.2%`) hashing internal sequential `u32` document IDs; and field-scoped queries (`QueryAst::FieldScope`, `13.7%`) allocating and re-hashing a second `HashMap`.

Adding a dense document-length array (`doc_lens: Vec<u32>`), switching internal ID maps to `hashbrown` with `foldhash` (a fast non-cryptographic hash), and filtering field-scoped scores in place via `sub_scores.retain(...)` propelled **Full-Text BM25** **`8.86×`** vs. baseline to **`18.5K QPS`** (p50 `1.47 ms`), overtaking Dragonfly (`16.2K QPS`), while `Text+KNN` reached **`11.7K QPS`** (`8.52×`).

#### Stage 4: The Mystery of `1.49K docs/s` — Eliminating Global `SEARCH_INDICES` Double-Write (`af2551f`)

Despite beating Dragonfly on BM25 and `TAG+KNN`, ingestion still crawled at **`1.49K docs/s`** (`13.4 s`) using only ~1.5 of 8 cores, and memory sat at `8.48K B/doc` (`182 MB` PSS).

Auditing the write hooks uncovered an architectural hangover: after we sharded search into lock-free per-shard index maps (`ShardDb::search_indices`), every `HSET`, `JSON.SET`, `DEL`, and `FT.CREATE` backfill *still* acquired the legacy global index registry's (`SEARCH_INDICES`) `RwLock.write()`!

```text
BEFORE (Legacy Global RwLock Double-Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (actually queried by FT.SEARCH)
       │
       └───────► Global SEARCH_INDICES RwLock.write()      (serializes 8 cores to ~1.5×!)
                 + builds a SECOND unused 20K-node HNSW graph (~63 MB dead RAM, L3 thrash)

AFTER (Lock-Free 8-Shard Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (all 8 cores index in parallel!)
  Global SEARCH_INDICES ──► Lightweight schema registry only (zero documents, zero write lock)
```

Demoting `SEARCH_INDICES` to a tiny schema-only registry and routing `FT.INFO` / `FT.ADD` directly across shards delivered an instant step-change:

- **Ingestion** jumped **`14.0×`** (`1.49K → 20.8K docs/s`, `0.96 s`).
- **Memory** dropped **`−43.5%`** (`8.48K → 4.79K B/doc`, `111 MB` PSS).
- **Every query workload jumped again** because the dead 63 MB graph stopped evicting hot HNSW pages from L3 cache: `Pure HNSW KNN-10` hit **`19.7K QPS`** and `BM25` hit **`21.8K QPS`**.

#### Stage 5: Ingestion `perf`, Prefetching & Compact Structs (`5d6800d`, `6ec3b2b`)

Two final targeted passes squeezed out the remaining CPU and memory overhead:

1. **Fast `inv_norm` in HNSW insertion & ad-hoc pre-filtering:** Wired single-dot-product AVX2 distance into neighbor pruning (`prune_neighbors`), upper-layer insertion descent (`18.8%` of ingestion CPU), and low-selectivity (≤10%) brute-force pre-filtering (`distance_to_key_fast`). Replaced stable `sort_by` with in-place `sort_unstable_by` and pre-allocated the candidate heap (`BinaryHeap::with_capacity(ef + 2)`).
2. **Dense bitset pre-filtering & `_mm_prefetch`:** Replaced per-node `HashMap` filter checks during in-graph HNSW traversal with a 1-cycle dense bitset lookup (`search_filtered_by_bitset`), and issued x86_64 `_mm_prefetch` hints (CPU software prefetch instructions) for the next neighbor's vector to hide L2/L3 cache-miss latency.
3. **Compact document & graph structs:** Removed per-insert schema cloning and duplicate 512 B vector copies inside per-document metadata (`DocMeta`), and boxed rarely used optional maps and quantized fields inside `DocMeta` and `HnswNode`, trimming another ~306 B/doc.

---

### 4. Deep Lessons & Trade-Offs

1. **Profile before you theorize.** Nobody would have guessed that `FieldScope` burned `13.7%` of BM25 CPU or that `prune_neighbors` bypassed `inv_norm` for `18.8%` of ingestion CPU. Ten-second `task-clock:u` profiles never lied.
2. **Fix architecture before tuning SIMD.** Precomputing `inv_norm` accelerated the HNSW inner loop, but deleting one forgotten global `RwLock` delivered a **`14.0×`** ingestion jump and lifted *every* query via cleaner L3 cache residency.
3. **Never pay SipHash or heap allocation inside dense integer loops.** Generation-stamped `VisitedTable`, dense `doc_lens`, and `foldhash` turned memory-bound loops into predictable L1/L2 hits.
4. **Shard-local trade-off (`K` vs. `K/N`):** Because each shard indexes its own keys lock-free, every shard returns `K` local candidates (not `K/N`) to guarantee exact global top-K merge. Writes scale linearly with cores and large scans parallelize cleanly, at the cost of a small ~15–30 µs scatter-gather overhead on tiny `< 1,000`-doc datasets.

---

### 5. Benchmarks & Reproduction

Committed benchmark results (`docs/benchmarks/search_hnsw.md`, 20K × 128D clustered vectors, 8 physical cores):

**Query Throughput & Latency (20K × 128D, 8 Cores):**

| Query Workload | Baseline (K QPS) | Baseline P50 (ms) | Cycle 4 (K QPS) | Rudis Final (K QPS) | Rudis P50 (ms) | Dragonfly v1.39 (K QPS) | Dragonfly P50 (ms) | Gain |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Full-Text BM25** | 2.08 | 13.9 | 21.8 | **24.1** | **1.11** | 17.0 | 1.81 | **11.6×** |
| **Pure HNSW KNN-10** | 2.78 | 10.6 | 19.7 | **20.3** | **1.27** | 17.9 | 1.70 | **7.31×** |
| **Text Pre-Filter KNN-10** | 1.38 | 21.2 | 15.6 | **16.4** | **1.53** | 14.4 | 2.10 | **11.9×** |
| **TAG Pre-Filter KNN-10 (10% sel.)** | 1.22 | 23.6 | 11.6 | **10.5** | **2.67** | 5.46 | 5.63 | **8.60×** |

**Recall, Ingestion & Memory Footprint (20K × 128D, 8 Cores):**

| Metric | Rudis Baseline | Rudis Cycle 4 | Rudis Final | Dragonfly v1.39 | Gain |
|---|---:|---:|---:|---:|---:|
| **Recall@10 (100 queries, %)** | 99.1 | 99.3 | **99.2** | 73.5 | — |
| **Ingestion Rate (K docs/s)** | 1.06 | 20.8 | **23.6** | 36.1 | **22.2×** |
| **Ingestion Time (s)** | 18.8 | 0.96 | **0.85** | 0.55 | — |
| **Memory per Doc (KB/doc)** | 12.1 | 4.79 | **3.73** | 2.63 | **−69.2%** |
| **Total Memory PSS (MB)** | 251 | 111 | **90.7** | 104 | — |

Rudis leads Dragonfly v1.39 across **all four query workloads** (`+41.5%` BM25, `+13.2%` Pure HNSW KNN-10 at **`99.2%` vs. `73.5%` Recall@10**, `+13.7%` Text+KNN, and **`1.92×`** TAG+KNN) while using **`13.0 MB` less total PSS** (`90.7 MB` vs. `104 MB`).

#### Reproducing Locally

```bash
cargo build --release
## Full-Text BM25 + HNSW + TAG/Text pre-filter benchmark (docs/benchmarks/search_hnsw.md)
python3 scripts/benchmark_search_hnsw.py
## Sub-millisecond LLM Semantic Cache demo (p50 = 0.71 ms)
python3 examples/semantic_cache/semantic_cache.py
```

---

## Part 9: Messaging & Streaming — Thread-per-Core Pub/Sub, Streams, and Native Kafka `9092` with Chunked NVMe/S3 Tiering

*Part 9 of [How Rudis Works Internally](README.md).*

Modern backends routinely deploy two separate stateful clusters for real-time messaging: Redis or Valkey for sub-millisecond Pub/Sub and Streams, and Kafka, Redpanda, or Apache Iggy for durable partitioned logs. Yet underneath, **Rudis already runs the exact same shared-nothing, thread-per-core `monoio` (`io_uring`) runtime** (a Rust async runtime built on Linux's asynchronous I/O ring interface) — complete with **`SO_REUSEPORT`** ingress (allowing every core to accept sockets directly on the same port without a central acceptor bottleneck), a native stream engine (`RudisStream`), zero-spin **`BlockHub`** long-poll wakeups (a per-shard async waiter registry that parks blocking readers as coroutines instead of OS threads), and **`O_DIRECT`** NVMe tiered storage (direct disk I/O that bypasses the OS page cache).

This part shows how Rudis unifies **in-memory Pub/Sub (`9.27M deliv/s` 1→100 fan-out, `1.88M ops/s` on 4 cores)**, **Durable Pub/Sub (`645K ops/s` at `20.2 MB` ΔRSS)**, **Redis Streams (`1.41M ops/s` `XADD`)**, and a **native Kafka `9092` gateway** with Apache Iggy-style immutable chunked NVMe/S3 tiering — outperforming official Apache Iggy `v0.10.0` on **both Produce (`1.33M msgs/s`, `1.14×`) and Fetch (`1.55M msgs/s`, `1.63×`)** with **`5.1×–8.4×` less RSS**.

---

### 1. Background: Why Thread-per-Core Messaging & Durable Logs Are Hard

Moving messaging onto a shared-nothing, multi-core engine introduces two classic problems:

1. **Cross-shard Pub/Sub fan-out:** In single-threaded Redis, `PUBLISH` scans one global channel table on the main thread. Across $N$ shared-nothing cores, a publisher on Shard 0 may target subscribers on Shards 3 and 7. Broadcasting unconditionally to all $N$ cores collapses throughput as core count grows, while a global `RwLock<HashMap>` reintroduces cross-core cache-line bouncing on every command.
2. **Whole-key tiering breaks append-only streams:** Standard key-value NVMe tiering evicts an entire key as one blob. For an append-only stream or Kafka partition, either the entire log stays pinned in RAM until OOM, or evicting the key forces a full-blob reload on the very next `XADD` or `Produce`.

Rudis solves the first with **striped lock-free presence bitmasks + pipeline squashing**, and the second with **immutable chunked NVMe/S3 log tiering**.

---

### 2. Architecture: Pub/Sub, Streams, Kafka `9092` & Immutable Chunked Tiering

#### 2.1 Thread-per-Core Pub/Sub & Sharded Pub/Sub (`src/pubsub.rs`, `src/router.rs`)

Each shard keeps its subscriber registries (the thread-local `PubSubHub` storing exact channels, glob patterns, and sharded channels) **100% thread-local (`RefCell`, zero locks)**. To skip shards that hold zero matching subscribers, Rudis maintains a tiny **striped atomic presence bitmask** — an array of 64-bit integers where bit `i` is `1` if shard `i` has at least one subscriber hashed to that stripe, letting publishers skip idle shards with a single atomic read:

```text
PUBLISH "orders:us" payload   (arrives on Shard 0)
   │
   ├── 1. Hash channel -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. Load 1 atomic u64: mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      Suppose mask = 0b0000_1000_0001  (only Shards 0 and 7 have subscribers!)
   ├── 3. Deliver locally on Shard 0 (zero-copy Bytes refcount clone)
   └── 4. Send SPSC mailbox message ONLY to Shard 7!
          (Shards 1–6 are NEVER woken!)
```

(Each cross-shard hop uses a lock-free single-producer, single-consumer **SPSC mailbox** ring.) For **Redis 7 Sharded Pub/Sub (`SPUBLISH` / `SSUBSCRIBE`)** — which binds each channel to a single cluster hash slot (`CRC16(channel) % 16384`) rather than broadcasting globally — messages route point-to-point to **1 owning shard** with zero bitmask scan and zero `PSUBSCRIBE` interference.

#### 2.2 Redis Streams on `io_uring` (`src/table.rs`, `src/block.rs`)

Each stream key lives on its owning shard (`target_shard(key)`), so non-blocking `XADD`, `XRANGE`, `XACK`, and `XCLAIM` run lock-free on one core. For blocking `XREAD BLOCK` and `XREADGROUP BLOCK`, waiters register lightweight async notification handles on **`BlockHub`** (Rudis's per-shard long-poll waiter table) and suspend as Monoio coroutines on their own `io_uring` ring (**zero OS thread-per-waiter**). The instant `XADD` appends an entry, the owning shard wakes only the waiting coroutines for that key in microseconds.

#### 2.3 Native Kafka `9092` Gateway & Live Redis Stream Interop (`src/kafka/`)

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

- **Partition-to-shard pinning:** Each Kafka `(topic, partition)` maps deterministically to `__kafka:{topic}:{partition}`, pinning all `Produce`, `Fetch`, and `ListOffsets` traffic for that partition to a single shard core with zero cross-core locks.
- **$O(1)$ offset mapping:** Kafka integer offsets (`0, 1, 2, ...`) map directly to valid Redis `StreamId { ms: 0, seq: offset + 1 }` (`0-1`, `0-2`, ...), turning range fetches into direct `BTreeMap::range` lookups.
- **Zero-spin long-polling:** Kafka `Fetch` with `max_wait_ms > 0` (the Kafka protocol's long-poll timeout for waiting until new records arrive) suspends on the exact same `BlockHub` table as `XREAD BLOCK`, waking immediately when a Kafka `Produce` or Redis `XADD` appends new records.
- **Live interop & `ConsumerGroup` support:** Messages written on port `9092` are immediately readable via `XLEN`/`XRANGE` on port `6379`. Kafka **`ConsumerGroup`** coordination — the protocol that assigns partitions across consumers and tracks each group's committed progress (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`) — stores offsets as standard KV keys (`__kafka_offset:{group}:{topic}:{partition}`), inheriting RDB, AOF, and replication automatically. All **Kafka `RecordBatch v2`** framing (Kafka's standard binary wire and on-disk container that packs multiple records with a header, starting `base_offset`, and checksum) and **Castagnoli `CRC32C`** checksums live natively in Rust with zero external Kafka crates.

#### 2.4 Immutable Chunked NVMe & S3 Tiering (Streams, Kafka & Durable Pub/Sub)

Borrowing Apache Iggy's segmented log design, Rudis's stream engine (`RudisStream`) splits every log into:

- **Hot RAM Tail (`entries`):** Only the newest writes live in DRAM.
- **Sealed Cold Chunks (`sealed_chunks`):** Once the active tail reaches `stream_chunk_bytes` (default `256 KB`), Rudis drains the oldest entries into a compact immutable chunk and offloads it asynchronously via the per-shard NVMe tier manager (`ShardTierManager::stash_record`, using `io_uring` `O_DIRECT` 4 KB-aligned extents with XXH3-64 checksums).
- **Transparent Cold Reads & GC:** Kafka `Fetch` (binary-searching each chunk's `first_offset`) and Redis `XRANGE`/`XLEN` transparently stitch cold NVMe chunks with the hot RAM tail. Retention GC reclaims expired disk blocks in place via Linux's hole-punching syscall (`fallocate(FALLOC_FL_PUNCH_HOLE)`) and enqueues async S3 `DELETE` when `--s3-snapshot-uri` archival is enabled. **Durable Pub/Sub** reuses the exact same chunked NVMe engine so published messages persist durably without ballooning RAM.

---

### 3. Optimization Journey: `perf` & Hot-Path Engineering

#### 3.1 Pub/Sub Pipeline Squashing (`6740198`)

Before optimization, Rudis led on no-subscriber `PUBLISH` (`3.38M ops/s`) thanks to the presence bitmask, yet trailed Dragonfly on **1→100 fan-out** (`2.66M` vs. `6.14M deliv/s`) and **64ch/64sub `PUBLISH`** (`394K` vs. `511K ops/s`).

`perf record -e task-clock:u` revealed **over 22% of total CPU** burned inside `flume` cross-thread responder channels and `io_uring` event-loop parking (`IoUringDriver::inner_park`). `PUBLISH` and `SPUBLISH` had not been wired into Rudis's pipeline-batching layer (`src/connection/squash.rs`, which groups pipelined commands by target shard), so every pipelined `PUBLISH` executed a sequential cross-shard `flume` round trip instead of coalescing into a single cross-shard batch (`ShardMessage::Batch`) — preventing subscriber sockets from coalescing writes into one `io_uring` submit.

```text
BEFORE (un-squashed P8/P16 PUBLISH pipeline):
  Publisher conn ──► cmd 1 ──► Router::publish ──► flume send/await (1 msg/wakeup)
                 ──► cmd 2 ──► Router::publish ──► flume send/await (22% CPU in flume!)

AFTER (squashed into remote_batches + BatchResponder):
  Publisher conn ──► [cmd 1..16] ──► squash.rs groups by target shard via presence_table
                                 ──► 1 ShardMessage::Batch per active shard
                                 ──► Lock-free BatchResponder + coalesced io_uring socket write!
```

Wiring `Publish` and `Spublish` into `squash.rs` and its lock-free `BatchResponder` (and hoisting connection-ID and RESP3 protocol checks out of the subscriber loop) jumped **1→100 fan-out `3.48×` to `9.27M deliv/s`** (cutting p99.9 latency `−37.5%` to **`564 µs`**), **64ch/64sub `PUBLISH` `2.56×` to `1.01M ops/s`**, and **`SPUBLISH` `2.15×` to `1.06M ops/s`**.

#### 3.2 Kafka `9092`, Durable Pub/Sub & S3 Hot-Path Optimizations

Benchmarking the Kafka gateway and Durable Pub/Sub head-to-head against Apache Iggy `v0.10.0` surfaced six concrete hot-path optimizations (covering Kafka framing, cold reads, S3 archival memory, and Write-Ahead Log durability):

| Optimization | Metric | Before | After | Gain |
|---|---|---:|---:|---:|
| **1. Batch timestamp caching** (`src/kafka/mod.rs`) | Produce (K msgs/s) | 662 | **967** | **+46.0%** |
| | Produce P99 (ms) | 3.69 | **0.91** | **−75.4%** |
| **2. Cached `pread` fd + 4-slot chunk LRU** (`tiering.rs`) | Cold Fetch (K msgs/s) | 604 | **773** | **+28.0%** |
| | Cold Fetch P50 (ms) | 5.51 | **4.55** | **−17.4%** |
| **3. HW SSE4.2 CRC32C + zero-copy framing** (`protocol.rs`) | Produce (M msgs/s) | 0.966 | **1.33** | **+37.6%** |
| | Fetch (M msgs/s) | 0.956 | **1.55** | **+61.9%** |
| **4. Parallel cross-shard fan-out** (`squash.rs`) | Durable `PUBLISH` (K ops/s) | 435 | **645** | **+48.2%** |
| | Durable `PUBLISH` P99 (ms) | 8.38 | **4.51** | **−46.2%** |
| **5. 4-worker parallel S3 uploader pool** (`s3.rs`) | NVMe + S3 ΔRSS (MB) | 26.3 | **8.91** | **−66.1%** |
| | NVMe + S3 P99 (ms) | 2.92 | **2.27** | **−22.4%** |
| **6. Raw RecordBatch v2 + WAL-as-Segment** (`log.rs`, `wal=none → write`) | Produce (M msgs/s) | 1.33 | **3.00** | **2.26×** |
| | Fetch (M msgs/s) | 1.55 | **3.63** | **2.34×** |

Here is how those pieces fit together on the Kafka hot path:

- **Zero-copy parsing & hardware checksums:** Batch timestamp caching removed per-record system-clock calls; a per-shard `pread()` file-descriptor cache (`pread` is the POSIX syscall that reads from an explicit file offset without moving a shared file cursor or taking a lock) eliminated repeated `open()`/`close()` calls; zero-copy buffer slicing (`Bytes::slice_ref`, referencing slices of the incoming network buffer without allocating) and hardware **SSE4.2 `CRC32C`** (`_mm_crc32_u64` CPU instructions) eliminated per-message copies and software checksum overhead.
- **Raw `RecordBatch v2` pass-through + WAL-as-Segment (`src/kafka/log.rs`):** A **WAL (Write-Ahead Log)** is an append-only durability file on disk — in `write` mode, batches are flushed to the OS page cache via `writev()` (a single vectored syscall that writes header + payload together, surviving process crashes and matching Apache Iggy's default); in `fdatasync` mode, each batch also calls `fdatasync()` to force data onto the physical SSD before replying (surviving power loss). Rather than deserializing each Kafka message and re-encoding it into a second tier file, Rudis validates `CRC32C` once, patches the 8-byte **`base_offset`** (the batch's starting partition offset at bytes `[0..8]`, which sits *outside* the CRC-covered `[21..]` range so the checksum remains valid), persists the raw batch with one `writev()`, and when RAM fills, replaces the in-memory bytes with a compact 24-byte WAL pointer (**`WalBatchRef`**, storing file offset + length) — **zero second disk write**. Cold reads stream straight from the WAL via `pread()`, and restart automatically recovers the log while truncating any torn tail frame.
- **Real-world SDK & operational compatibility:** Out-of-the-box `franz-go v1.22.4` passes end-to-end with zero client workarounds, including **KIP-511** `ApiVersions` negotiation, **`InitProducerId`**, LZ4 compression, **KIP-345** static membership (`group.instance.id` zero-rebalance rolling restarts) + `cooperative-sticky` preference, and **KIP-848** server-side `ConsumerGroupHeartbeat` (API Key 68). Rolling WAL segments (`64 MiB` default) automatically archive to S3 with a cold-segment manifest, reclaim unreferenced segments on `retention_bytes` GC, write `KDEL` tombstones so deleted topics never resurrect on restart, fan out multi-partition requests in parallel ($O(1)$ cross-shard RTT), and serve immutable rolled cold segments via lock-free cross-shard `pread` so read-hotspot fanout scales across all cores.

---

### 4. Deep Lessons & Trade-Offs

1. **Striped presence bitmasks trade rare false positives for zero locks.** Two unrelated channels can occasionally hash to the same stripe bit, causing at most one no-op shard check — **never** a dropped message (zero false negatives).
2. **Coalescing beats raw per-message speed.** Both Pub/Sub squashing (`3.48×` fan-out) and Kafka in-place batch framing (`+61.9%` Fetch) won by amortizing syscalls, wakeups, and allocations across batches.
3. **Kafka gateway scope & WAL-as-Segment lesson:** Rudis's native Kafka `9092` gateway delivers single-node and replicated Redis+Kafka streaming without a Raft/KRaft cluster coordinator. Our first WAL implementation suffered a `1.47×` deficit on 4 KB durable `Produce` (`196K` vs. Iggy's `288K msgs/s`) because it wrote large durable batches twice (once to the WAL, once to the `O_DIRECT` NVMe tier file). Unifying the per-shard WAL directly as the cold segment (`WalBatchRef` pointers + direct `pread`, zero second write) jumped 4 KB durable `Produce` by **`+85.6%`** (`364K msgs/s`, tying Iggy) while cutting server RSS to **`28.0 MB`** (`9.20×` less than Iggy). Teams requiring multi-broker ISR consensus with hundreds of terabytes of distributed partitions should still use a dedicated Kafka/Redpanda cluster; teams running edge/service-level event buses alongside Redis can collapse two clusters into one binary.
4. **Multi-stream `XREAD BLOCK` bookkeeping:** Blocking across streams owned by different shards registers a lightweight waiter handle per touched shard and cancels sibling handles on first wakeup — minor extra bookkeeping in exchange for full multi-core scaling on independent streams.

---

### 5. Benchmarks & Reproduction

All 4-core Kafka, Pub/Sub, and Streams numbers come from `docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json` (32-physical-core Linux VM, server pinned to 4 physical cores, clients on disjoint cores); 8-core fan-out numbers come from `docs/benchmarks/pubsub.md`.

#### 5.1 Rudis Kafka (`9092`) vs. Official Apache Iggy `v0.10.0` (Strict Apples-to-Apples Durability, 4 Cores, 4 Partitions)

**Suite A — Small Payloads (`200K × 256 B`, 100 msgs/batch, matching WAL durability):**

| Engine & Mode | Produce (M msgs/s) | Produce BW (MB/s) | Produce P50 (ms) | Fetch (M msgs/s) | Fetch BW (MB/s) | Fetch P50 (ms) | RSS (MB) | Fetch Gain |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0 (`wal=none`)** | 1.93 | 471 | **0.078** | 2.22 | 543 | 0.099 | 56.1 | **2.22×** |
| **Rudis 0.2.0 (`wal=write`, matches Iggy)** | **3.00** | **732** | 0.114 | **3.63** | **886** | **0.072** | 26.8 | **3.63×** |
| **Rudis 0.2.0 (`wal=fsync`, per-batch)** | 2.58 | 631 | 0.115 | 2.91 | 710 | 0.110 | **26.6** | **2.90×** |
| **Apache Iggy `v0.10.0` (default WAL)** | 1.41 | 360 | — | 1.00 | 256 | — | 250 | 1.00× |

Under matching OS-cached WAL durability (`--kafka-wal-sync write`), Rudis leads Apache Iggy `v0.10.0` by **`2.13×` on Produce** and **`3.63×` on Fetch** at **`9.33×` less RSS**. Even with per-batch `fdatasync()` + crash recovery enabled (`--kafka-wal-sync fsync`), Rudis beats Iggy's default OS-cached WAL by **`1.84×` Produce / `2.90×` Fetch**.

**Suite B — Large Payloads & Cold NVMe Replay (`60K × 4 KB` ≈ `245 MB` raw, 50 msgs/batch):**

| Engine & Mode | Produce (K msgs/s) | Produce BW (GB/s) | Produce P50 (ms) | Cold Fetch (K msgs/s) | Fetch BW (GB/s) | Fetch P50 (ms) | RSS (MB) | Fetch Gain |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0 (`wal=none`)** | 275 | 1.07 | **0.287** | 367 | 1.43 | 0.268 | 67.7 | **1.29×** |
| **Rudis 0.2.0 (`wal=write`, zero-copy WAL-as-Segment)** | **398** | **1.55** | 0.417 | **601** | **2.35** | **0.255** | **30.8** | **2.11×** |
| **Apache Iggy `v0.10.0` (default WAL)** | 343 | 1.40 | — | 285 | 1.17 | — | 209 | 1.00× |

With zero-copy `Bytes::try_into_mut()` in-place offset patching + WAL-as-Segment eliminating double writes, Rudis **beats Apache Iggy `v0.10.0` on 4 KB durable Produce by `1.16×` (`398K` vs. `343K msgs/s`)**, leads cold Fetch by **`2.11×` (`2.35` vs. `1.17 GB/s`)**, and holds the entire 245 MB dataset in **`30.8 MB` RSS (`6.79×` less RAM)**!

With S3 archival enabled (`nvme_plus_s3_4_workers`), Rudis sustains **`439K msgs/s`** (p50 `0.66 ms`, p99 `2.27 ms`) while uploading 424 chunks (`62.4 MB`) at **`8.91 MB` ΔRSS**.

#### 5.2 In-Memory Pub/Sub, Durable Pub/Sub & Streams (4 Cores, 64 Channels/Streams, 128 B)

| Workload & Metric (`memtier` `-t 4 -c 16 -P 16`) | Rudis 0.1.0 | Valkey 9.2 | Dragonfly v2.1 | Gain (vs. Valkey) |
|---|---:|---:|---:|---:|
| **In-Memory `PUBLISH` (M ops/s)** | **1.88** | 1.20 | 1.72 | **1.57×** |
| **In-Memory `PUBLISH` P99 (ms)** | **1.15** | 2.13 | 1.34 | **−46.0%** |
| **Durable `PUBLISH` (K ops/s)** | **645** | N/A | N/A | — |
| **Durable `PUBLISH` P99 (ms)** | **4.51** | N/A | N/A | — |
| **Durable `PUBLISH` ΔRSS (MB)** | **20.2** | N/A | N/A | — |
| **Stream `XADD` (K ops/s)** | **983** | 488 | 943 | **2.01×** |
| **Stream `XADD` ΔRSS (MB)** | — | 434 | 830 | — |

Durable `PUBLISH` persists **3.87M messages** to NVMe in 6 seconds using only **`20.2 MB` ΔRSS** — **`21.5×` less RAM** than Valkey `XADD` and **`41.2×` less RAM** than Dragonfly `XADD`.

#### 5.3 8-Core Pub/Sub Fan-Out & Streams (`docs/benchmarks/pubsub.md`, `subsystems.md`)

| Workload (8 Physical Cores) | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | Gain (vs. Valkey) |
|---|---:|---:|---:|---:|
| **No-Sub `PUBLISH`, P16 (M ops/s)** | **3.55** | 0.854 | 1.82 | **4.16×** |
| **1→100 Fan-Out, P8 (K ops/s)** | **104** | 34.9 | 63.1 | **2.98×** |
| **1→100 Fan-Out Deliveries, P8 (M deliv/s)** | **9.27** | 3.10 | 6.25 | **2.99×** |
| **1→100 E2E P99.9 Latency (ms)** | **0.564** | 0.961 | 1.07 | **−41.3%** |
| **64ch/64sub `PUBLISH`, P16 (M ops/s)** | **1.01** | 0.558 | 0.481 | **1.81×** |
| **64ch/64sub `SPUBLISH`, P16 (M ops/s)** | **1.06** | 0.567 | 0.513 | **1.87×** |
| **Streams `XADD`, P16 (M ops/s)** | **1.41** | 0.322 | 1.13 | **4.38×** |
| **Streams `XREAD`, P16 (M ops/s)** | **0.894** | 0.189 | 0.250 | **4.73×** |

#### Reproducing Locally

```bash
cargo build --release --example kafka_bench
## Start Rudis with Redis (6379) + Kafka (9092) + matching WAL durability + NVMe tiering
./target/release/rudis --threads 4 --kafka-port 9092 --kafka-wal-sync write --dir /mnt/nvme/rudis --aof false
## Run native Rust Kafka Produce + Fetch benchmark (4 partitions x 500 batches x 100 msgs x 256 B)
./target/release/examples/kafka_bench 127.0.0.1:9092 4 500 100 256
## Run 4 KB cold NVMe replay benchmark (~245 MB raw)
./target/release/examples/kafka_bench 127.0.0.1:9092 4 300 50 4096
## Run Pub/Sub fan-out benchmark
python3 scripts/benchmark_pubsub.py
```

---

## Part 10: Self-Driving Operations — Hardware Auto-Configure, `AUTOTUNE`, and Cloud Gray-Failure Self-Healing

*Part 10 of [How Rudis Works Internally](README.md).*

Most in-memory databases ship with conservative single-core defaults (`maxmemory 0`, no CPU affinity, no NUMA awareness, no built-in telemetry) and assume a dedicated SRE team will hand-tune every host. On a modern multi-socket Linux VM or Kubernetes pod, that assumption breaks in two ways:

1. **Day-0 misconfiguration:** Placing two shard threads on sibling **SMT** (Simultaneous Multithreading — e.g., Hyper-Threading, where two logical CPUs share one physical core's execution units) hyper-threads halves throughput; pinning shard 0 onto the network card's **IRQ** (hardware interrupt) core spikes tail latency; ignoring Linux **cgroup v2** (`memory.max`, the container RAM limit enforced by Docker/Kubernetes) triggers silent OOM kills.
2. **Day-2 cloud gray failures:** The process is alive and `/healthz` returns `200 OK`, yet a stalled replica's output buffer quietly pushes the master toward OOM, a noisy-neighbor VM steals 30% of one shard's CPU, or a degraded EBS/PD volume stalls `fsync` (the system call that flushes writes to physical disk) for 200 ms.

Rudis embeds a **self-driving operational layer** directly into the binary — combining startup hardware auto-configuration (`src/autoconfig.rs`, which probes host/container topology before spawning shards), built-in `TS.*` self-monitoring (`src/timeseries.rs`, Rudis's native time-series store), closed-loop `AUTOTUNE` (`src/autotune.rs`, the background self-tuning controller), zero-overhead slow-query diagnosis (`src/slowlog.rs`, the slow-command recorder and classifier), and three zero-config gray-failure safeguards.

---

### 1. Architecture: Zero Hot-Path Overhead by Construction

The non-negotiable rule for any self-monitoring or self-healing engine inside a sub-millisecond database is **zero overhead on the fast path**. Rudis enforces this by isolating every operational component off the request hot path:

```mermaid
flowchart LR
    BOOT["Startup Probe (src/autoconfig.rs)<br/>SMT / NUMA / /proc/interrupts / cgroup v1&v2"] --> PIN["Pin Shards to Physical Cores<br/>MPOL_PREFERRED + Reserve IRQ Cores"]
    TICK["Shard 0 1s Background Tick (src/autotune.rs)<br/>Ring Buffer (<512 KiB) + /proc/stat + IO PSI"] --> TS["Built-in TS.* Keys (src/timeseries.rs)<br/>+ Prometheus /metrics"]
    TICK --> LOOP["Closed-Loop AUTOTUNE<br/>off | observe | suggest | auto"]
    TICK --> GRAY["3 Gray-Failure Safeguards<br/>Slow Replica | CPU Steal | Slow Disk"]
    SLOW["Slow-Only Path (duration >= slowlog threshold)<br/>0 ns on Fast Commands"] --> DIAG["AUTOTUNE DIAGNOSE & REPORT JSON"]
```

Four design invariants govern the entire layer:
1. **Zero false positives:** Every alert and automatic action requires multi-second **hysteresis** (a sustained threshold window so brief spikes never trigger flapping) and multi-signal gating, so transient bursts never cause disconnects or migrations.
2. **Protect the master first:** When a degraded peer or disk threatens node stability, Rudis sheds or degrades only the offending component.
3. **Zero manual configuration:** Gray-failure safeguards reuse existing limits (`maxmemory`, `client-output-buffer-limit`, and `autoconfig`'s permitted `cpuset` — the set of CPU cores the OS or container allows Rudis to use) rather than adding knobs operators must remember.
4. **Bounded memory:** Internal 1-second (3,600 samples = 1 h) and 1-minute downsampled (1,440 samples = 24 h) ring buffers occupy **< 512 KiB** total.

---

### 2. Startup Hardware Auto-Configure (`src/autoconfig.rs`)

Enabled by default (`--auto-configure`), `src/autoconfig.rs` probes the host and container topology before spawning shard threads and builds an explicit `AutoConfigPlan` (the finalized core-pinning, NUMA, and memory-budget plan):

| Probe | Source | Automatic Action |
|---|---|---|
| **Physical cores vs. SMT** | `/sys/devices/system/cpu/` + `sched_getaffinity` | Deduplicates SMT siblings and pins each shard strictly to a distinct physical core — never placing two shards on hyper-threads of the same core. |
| **NUMA locality** | Node topology masks | Keeps shards on a single **NUMA** (Non-Uniform Memory Access — multi-socket servers where remote-socket RAM is slower) node when enough physical cores fit, and sets `MPOL_PREFERRED` (Linux's policy preferring local-node RAM with safe fallback) per shard. |
| **Network IRQ reservation** | `/proc/interrupts` | Identifies the busiest hardware/NIC IRQ cores and reserves them for OS and SoftIRQ (deferred kernel network processing) instead of blindly pinning Shard 0 onto CPU 0. |
| **Container cgroup limits** | cgroup v1 & v2 (`cpu.max`, `memory.max`) | Computes `effective_memory = min(host_ram, cgroup_ram)` and derives a safe `maxmemory` budget with headroom for OS page cache, allocator fragmentation, and fork-less CoW. |
| **Kernel socket limits** | `/proc/sys/net/core/somaxconn`, `RLIMIT_NOFILE` | Enables `SO_INCOMING_CPU` (steering each connection to the CPU core that received its packets), scales the TCP listen backlog, and warns or overrides unsafe `--threads` / `--maxmemory` combinations while always respecting explicit valid user flags. |

---

### 3. Built-In `TS.*` Self-Monitoring, Closed-Loop `AUTOTUNE`, and Zero-Overhead Diagnosis

#### 3.1 Built-In `TS.*` Self-Metrics (`src/timeseries.rs`)
Operators shouldn't need to deploy Prometheus and Grafana just to answer *"what happened to hit ratio 10 minutes ago?"* Every second, Shard 0's background tick writes **10 live server metrics** (`rudis:metrics:ops_per_sec`, `mem_pressure_pct`, `evicted_per_sec`, `hit_ratio_pct`, `connected_clients`, `slowlog_delta`, `repl_max_obuf_pct`, `repl_max_ack_lag_s`, and more) directly into standard RedisTimeSeries keys (`TS.GET`, `TS.RANGE`, `TS.MGET`, `TS.MRANGE`, `TS.QUERYINDEX source=rudis`) while exporting the same gauges to Prometheus `/metrics`.

#### 3.2 Closed-Loop `AUTOTUNE` (`src/autotune.rs`)
`AUTOTUNE` runs in one of four explicit safety levels — `off | observe | suggest | auto` (default `observe`) — with hysteresis, a **30 s cooldown**, automatic rollback if throughput or latency degrades, and a full audit log (`AUTOTUNE HISTORY`).

In `auto` mode, it safely adapts five runtime controls:
- **`hot-key-cache` & `hot-slot-rebalance`:** Engages skew protection only when hot-key/hot-slot imbalance persists.
- **`cross-shard-spin`:** Adapts mailbox spin thresholds to actual cross-shard traffic.
- **`string-compression`:** Automatically enables adaptive LZF compression when memory pressure reaches **`>= 80%`** of `maxmemory`.
- **`tiered-offload-threshold`:** Adjusts NVMe spill aggressiveness as RAM tightens.

#### 3.3 Zero-Overhead `AUTOTUNE DIAGNOSE` & `AUTOTUNE REPORT`
`AUTOTUNE DIAGNOSE` (a live command that classifies recent slow queries by root cause) and `AUTOTUNE REPORT` (a single-call JSON health dump) live in `src/slowlog.rs` + `src/autotune.rs`. Classification executes **strictly on the slow-only path** (`duration_us >= slowlog-log-slower-than`), adding **0 ns** to fast commands. Every slow entry is classified into a concrete root cause:

- `O_N_FULL_SCAN` (e.g., `KEYS *`, unbounded `HGETALL`/`SMEMBERS`)
- `LARGE_BATCH_OR_PAYLOAD`
- `LUA_SCRIPT_EXECUTION`
- `MULTI_KEY_CROSS_SHARD`
- `MEMORY_PRESSURE_EVICTION`
- `HIGH_CONCURRENCY_CONTENTION`
- `EVENT_LOOP_OR_OS_STALL`

Running `AUTOTUNE REPORT` returns a single structured JSON snapshot containing hardware topology, 60-second trends, active alerts, tuning history, and slow-query root-cause breakdowns — designed for human operators, dashboards, or automated triage agents.

---

### 4. Three Zero-Config Cloud Gray-Failure Safeguards

Sampled once per second on Shard 0's background tick, three surgical safeguards protect live nodes from the most common cloud VM gray failures:

#### 4.1 Slow Replica Backpressure → Protect-Master
- **Telemetry:** `ReplicationHub::replica_health_snapshot()` (the replication hub's per-replica health aggregator) tracks the worst online replica's `obuf_pct` (output-buffer usage against `client-output-buffer-limit replica`) and `ack_lag_secs`, exporting `rudis:metrics:repl_max_obuf_pct` and `rudis:metrics:repl_max_ack_lag_s`.
- **Alert (`SLOW_REPLICA`):** Fires after **5 consecutive seconds** of `obuf_pct >= 75%` or (`ack_lag >= 10 s` and `obuf >= 1 MiB`).
- **Safeguard:** While master memory is healthy (`< 85%`), Rudis only warns — never prematurely disconnecting a replica. Once master memory reaches **`>= 85%`** AND the slowest replica remains backed up (`obuf_pct >= 70%` or `obuf >= 16 MiB && ack_lag >= 5 s`) for **3 consecutive seconds**, Rudis disconnects **only that single slowest replica** (with a **30 s cooldown**), immediately reclaiming its output buffer while keeping healthy replicas online.

#### 4.2 Per-Core Hypervisor CPU Steal → Dynamic Core Avoidance
**CPU steal** is time a cloud VM's virtual CPU waits to run because the host hypervisor gave the physical core to another tenant's VM. In a thread-per-core engine, one noisy-neighbor core spikes p99 latency on a single shard while other shards sit idle.
- **Telemetry:** Each shard registers its Linux kernel `tid` (thread ID) and pinned CPU at startup. Once per second, `AUTOTUNE` parses per-CPU `steal` jiffies from `/proc/stat` (~5 µs) and exports `rudis_autotune_cpu_max_steal_pct`.
- **Alert & Avoidance (`NOISY_NEIGHBOR_CORE`):** After **5 s** of `steal >= 15%`, Rudis logs a warning naming the exact `shard_id` and `cpu_id`. At **`>= 20%` for 5 s**, if an unallocated spare core exists inside Rudis's permitted `cpuset` (excluding IRQ-reserved cores and other shards' cores) with `steal <= 5%` (at least 10% cleaner), Rudis migrates **only that shard** via `sched_setaffinity(2)` (the Linux syscall that re-pins a thread to a CPU core) with a **60 s anti-ping-pong cooldown**.

#### 4.3 Slow Disk / AOF `fsync` & IO PSI → Automatic Degradation
**Linux PSI** (Pressure Stall Information, exposed at `/proc/pressure/io`) reports the percentage of time tasks are stalled waiting on disk I/O.
- **Telemetry:** Tracks peak `file.sync_data()` duration in `src/aof.rs` (Rudis's Append-Only File durability writer, via `take_max_aof_fsync_ms`) alongside Linux `/proc/pressure/io` (`some avg10` IO PSI).
- **Safeguard (`SLOW_DISK_IO`):** After **3 consecutive seconds** of `aof_fsync >= 100 ms` or `IO PSI >= 20%`, Rudis emits `SLOW_DISK_IO` and automatically enables `CONFIG SET no-appendfsync-on-rewrite yes` to shield foreground p99 latency during AOF rewrites.

All three gray-failure signals are pre-wired into `deploy/monitoring/prometheus-alerts.yaml`, the Helm `PrometheusRule`, and Panels 11–12 of `deploy/monitoring/grafana-dashboard.json`.

---

### 5. Measured Results

#### Adaptive LZF String Compression (`100,000 × ~1 KiB` JSON, 4 Threads, Release Build)

| Mode | `used_memory` (MiB) | RSS (MiB) | `SET 100K` (s) | `GET 10K` (ms) | Gain |
|---|---:|---:|---:|---:|---|
| `string-compression no` (default) | 106 | 134 | 0.721 | 46.2 | Baseline |
| `string-compression yes` (`auto` at `>= 80%` RAM) | **20.3** | **47.8** | 0.810 | 49.9 | **−80.8% RAM, −64.4% RSS** |

#### Gray-Failure Safeguard Verification (Live Release Cluster)

| Safeguard | Injected Fault | Automatic Action | Reaction (s) |
|---|---|---|---:|
| **Slow-Replica Protect-Master** | Healthy + stalled TCP replica, master RAM `>= 85%` | Disconnects only slow replica; healthy stays online | **0.20–0.40** |
| **Per-Core CPU Steal Avoidance** | `>= 20%` steal on 1 shard, clean spare core available | Migrates affected shard via `sched_setaffinity(2)` (60 s cooldown) | **5.0** |
| **Slow-Disk IO Degradation** | `aof_fsync >= 100 ms` or IO PSI `>= 20%` | Emits `SLOW_DISK_IO`; enables `no-appendfsync-on-rewrite yes` | **3.0** |

---

### 6. Trade-Offs, Limitations, and How to Reproduce

- **Adaptive LZF CPU cost:** Enabling `string-compression yes` adds **8–12% CPU** on `SET`/`GET` of compressible payloads — worth activating automatically under memory pressure (`>= 80%` RAM), unnecessary when RAM is plentiful.
- **CPU steal spare-core requirement:** Per-core steal avoidance can only migrate a shard when an unallocated clean core exists inside Rudis's permitted `cpuset`; if every permitted core already runs a shard, Rudis alerts without stealing another shard's core.
- **Slow-disk durability trade-off:** Auto-enabling `no-appendfsync-on-rewrite yes` slightly widens the crash-durability window during slow-disk AOF rewrites in exchange for keeping foreground tail latency bounded.

```bash
cargo build --release
## Verify the three gray-failure safeguards (unit + live E2E)
cargo test --lib test_slow_replica_alert_and_master_protection
cargo test --lib test_noisy_neighbor_steal_alert_and_core_avoidance
cargo test --lib test_slow_disk_io_alert_and_auto_degradation
cargo test --test e2e_replication test_slow_replica_protect_master_keeps_healthy_replica_e2e -- --exact
```

---

*Previous: [Part 9: Pub/Sub, Streams, and the Native Kafka Gateway](09-pubsub-streams-and-kafka-gateway.md) | Next: [Part 11: Cloud-Native Rudis — Zero-Dependency S3, K8s Operator, and One-Command DX](11-cloud-native-s3-k8s-operator-and-dx.md) | [Series Index](README.md)*

---

## Part 11: Cloud-Native Rudis — Zero-Dependency S3, Kubernetes Operator, and One-Command DX

*Part 11 of [How Rudis Works Internally](README.md).*

A fast storage engine only gets adopted if it is effortless to run on a laptop, back up to object storage, and operate on Kubernetes. Yet cloud-native infrastructure around databases often turns into bloat: pulling a 400-crate AWS SDK (and a second `tokio` work-stealing async runtime) into a `monoio` (a thread-per-core Rust async runtime built on Linux's `io_uring` interface) binary, maintaining sprawling multi-**CRD** (Custom Resource Definition — a Kubernetes API extension for custom resources) Kubernetes operators, or forcing new developers to hand-wire Docker, Prometheus, and **seccomp** (Linux's system-call filter for containers) profiles before running their first `SET`.

In this part, we cover the three pieces that make Rudis cloud-native and approachable out of the box:

1. **Zero-dependency AWS SigV4 S3 client (`src/s3.rs`):** Rudis's built-in object-storage client, unifying **RDB** (Redis's binary point-in-time snapshot) cold-start restore/backup with cold Kafka/Stream chunk archival and retention GC.
2. **Minimalist Rudis Kubernetes Operator (`deploy/k8s/operator/`):** A lightweight Go controller modeled on the Dragonfly Operator's single-CRD ergonomics, adapted to standard `INFO replication` and `REPLICAOF` failover.
3. **One-command DX (`src/doctor.rs`, `docker-compose.dev.yml`, `deploy/homebrew/rudis.rb`):** Built-in CLI diagnostics for host preflight checks, redacted support bundles, and instant local stacks.

---

### 1. Architecture: One S3 Layer, One CRD, One Dev Command

```mermaid
flowchart LR
    K8S["Rudis K8s Operator (Go)<br/>Single CRD: kind: Rudis"] -->|Reconcile Pods & REPLICAOF| PODS["Rudis Pods (6379 + 9092 + 9121)<br/>io_uring Seccomp Profile"]
    PODS -->|Cold-Start Restore & Async BGSAVE| S3["Zero-Dep SigV4 S3 Client (src/s3.rs)<br/>4-Worker Pool · ring + rustls"]
    PODS -->|Sealed Chunks & Retention GC| S3
    S3 -->|HTTPS System CA / HTTP| OBJ["AWS S3 / Cloudflare R2 / MinIO"]
    DEV["Developer Laptop<br/>rudis doctor · support-bundle · compose"] --> PODS
```

Every piece follows the same principle: **zero unnecessary runtime dependencies and minimal moving parts**.

---

### 2. Zero-Dependency AWS SigV4 S3 Client (`src/s3.rs`)

#### Why We Didn't Pull `aws-sdk-s3`
Rudis already links `ring` and `rustls` for TLS 1.3 and runs a `monoio` (`io_uring`) runtime on its shard threads. Pulling `aws-sdk-s3` would drag in `tokio`, `hyper`, and hundreds of transitive crates, bloat compile times, and risk blocking shard loops. Instead, `src/s3.rs` (Rudis's built-in object-storage client) implements a **~720-line pure-Rust HTTP/1.1 + HTTPS S3 client** directly on `ring` and `rustls`, using **AWS SigV4** (AWS Signature Version 4 — the HMAC-SHA256 request-signing scheme used by AWS S3, Cloudflare R2, and MinIO):

- **System CA Root Certs (`load_system_root_certs`):** Reads OS certificate bundles from `/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt`, `/etc/ssl/cert.pem`, or `/etc/ssl/ca-bundle.pem` for HTTPS endpoints (AWS S3, Cloudflare R2, GCS S3-compatible), while supporting plain HTTP for local MinIO.
- **One Flag for Everything (`--s3-snapshot-uri s3://bucket/prefix`):**
  1. **Cold-start RDB restore (`restore_rdb_if_missing`):** If a fresh Kubernetes pod boots with an empty volume, Rudis downloads `{prefix}/rdb/latest.rdb` atomically via a `.rdb.s3tmp` rename *before* opening client traffic.
  2. **Async RDB upload (`upload_rdb_async`):** After `SAVE` or `BGSAVE`, a dedicated background thread uploads the snapshot without touching shard event loops.
  3. **Cold Stream/Kafka chunk archival & retention GC (`enqueue_chunk_upload`, `enqueue_chunk_delete`, `get_chunk_from_s3`):** Sealed 256 KB NVMe chunks are enqueued non-blockingly (`flume::bounded(2048)`) to `{prefix}/kafka/{stream}/{offset:020}.seg`. Expired chunks enqueue async `DELETE`, and cold reads fall back transparently to S3 if local NVMe cache is absent.

#### Cutting S3 Archival ΔRSS by −66.1% with a 4-Worker Uploader Pool
Our first S3 implementation used a single background upload thread. Under sustained Kafka/Stream ingestion (**424 sealed chunks / 62.4 MB**), a single HTTP/1.1 uploader could not drain the `flume` queue as fast as four shards sealed chunks, causing pending `Vec<u8>` payloads to pile up in RAM (`ΔRSS = 26.3 MB`).

Replacing the single thread with a **4-worker parallel uploader pool** (`rudis-s3-<port>-0..3`) sharing the bounded channel drained chunks as fast as they sealed — cutting server **ΔRSS by −66.1%** and trimming p99 ingest latency by **−22.4%**:

| S3 Archival Mode (424 Chunks / 62.4 MB) | ΔRSS (MB) | Ingest P99 (ms) | Gain |
|---|---:|---:|---|
| Single uploader thread | 26.3 | 2.92 | Baseline |
| **4-worker parallel pool** | **8.91** | **2.27** | **−66.1% ΔRSS, −22.4% P99** |

---

### 3. Minimalist Rudis Kubernetes Operator (`deploy/k8s/operator/`)

A **Kubernetes Operator** is an in-cluster controller that continuously runs a **reconciliation loop** — watching live pods and issuing commands until actual cluster state matches your desired YAML spec. Many Redis operators expose dozens of CRDs and require separate Sentinel deployments. We adopted the **Dragonfly Operator's single-CRD ergonomics** (`rudis.io/v1alpha1`, `kind: Rudis`, shortname `rd`) while adapting the reconciler (`internal/controller/reconciler.go`, the Go reconciliation loop) to Rudis's standard protocol and flags:

| Area | Dragonfly Operator | Rudis Operator |
|---|---|---|
| **CRD** | `dragonflydb.io/v1alpha1` `Dragonfly` | `rudis.io/v1alpha1` `Rudis` (`rd`) |
| **Container Flags** | `--alsologtostderr`, `--proactor_threads`, `--admin_port` | `--port 6379`, `--threads`, `--maxmemory`, `--kafka-port`, `--s3-snapshot-uri` |
| **Failover & Topology** | Dragonfly `REPLICAOF` + `DFLYCLUSTER` | Standard `INFO replication`, `REPLICAOF <master> 6379`, `REPLICAOF NO ONE` |
| **Snapshots & Tiering** | `DFLY LOAD` / S3 | `--s3-snapshot-uri s3://...` (RDB cold-start restore + cold chunk archive) |
| **Linux `io_uring`** | Default seccomp | `seccompProfile: Unconfined` or `deploy/seccomp/rudis-io-uring.json` |

#### Highest-Offset Primary Election (`PlanTopology`)
On every reconcile loop, `PlanTopology` (the primary-election planner in `reconciler.go`) probes ready pods via `SendRESP` (a minimal raw **RESP** — Redis Serialization Protocol — client helper) with `INFO replication` and parses `role`, `master_host`, and `slave_repl_offset`:
1. If a ready pod is already `master`, keep it as primary and issue `REPLICAOF <master-ip> 6379` to any pod not yet replicating from it.
2. If no ready `master` exists, elect the ready replica with the **highest `slave_repl_offset`** (breaking ties deterministically by pod name), promote it with `REPLICAOF NO ONE`, re-point remaining replicas to its IP, and update pod `role=master|replica` labels so Kubernetes Services route traffic immediately.

```yaml
apiVersion: rudis.io/v1alpha1
kind: Rudis
metadata:
  name: rudis-sample
spec:
  image: ghcr.io/warrenzhu25/rudis:latest
  replicas: 3
  threads: 4
  maxmemory: 2gb
  kafkaPort: 9092
  s3SnapshotUri: s3://rudis-backups/prod
  seccompProfile: Unconfined
```

---

### 4. One-Command Developer Experience

#### `rudis doctor` & `rudis support-bundle` (`src/doctor.rs`)
Implemented in `src/doctor.rs` (Rudis's built-in diagnostics subcommand suite):
- **`rudis doctor [--addr host:port] [--no-connect]`:** Runs a 1-second host and live-instance preflight check — verifying platform/CPU count, whether Linux `io_uring` is active (printing the exact Docker `--security-opt seccomp=./deploy/seccomp/rudis-io-uring.json` hint if blocked), `RLIMIT_NOFILE` (open file-descriptor limit, recommended `>= 10,000`), `vm.overcommit_memory` (Linux's virtual-memory allocation policy), **Transparent Huge Pages (THP)** (kernel page coalescing that can cause latency spikes), plus live `PING`, `INFO`, and `SLOWLOG LEN`.
- **`rudis support-bundle [--addr host:port] [-o file]`:** Collects host info, `INFO ALL`, `SLOWLOG GET 20`, `LATENCY LATEST`, and `CONFIG GET *` into a single shareable diagnostic file — automatically redacting sensitive keys (`requirepass`, `masterauth`, `tls-key-file-pass`, `s3-snapshot-uri`) to `<REDACTED>` before writing to disk.

#### `docker-compose.dev.yml` & Homebrew (`deploy/homebrew/rudis.rb`)
- **Full local stack in one command:** `docker compose -f docker-compose.dev.yml up --build` boots Rudis (`6379` RESP + `9092` Kafka + `9121` Prometheus `/metrics`, pre-configured with `deploy/seccomp/rudis-io-uring.json`), MinIO S3 (auto-creating the `rudis` bucket), Prometheus, and Grafana pre-loaded with Rudis's dashboard.
- **macOS / Linux Homebrew:** `brew tap warrenzhu25/tap && brew install rudis` installs the binary with a launchd/systemd service definition running ports `6379`, `9092`, and `9121`, verified by `rudis doctor --no-connect`.

---

### 5. Trade-Offs, Limitations, and How to Reproduce

- **Minimalist S3 client scope:** `src/s3.rs` intentionally implements single-part `PUT`/`GET`/`DELETE` with SigV4 (using `Connection: close` per request) rather than multipart uploads or STS AssumeRole token refresh. For multi-gigabyte RDBs or IRSA/OIDC short-lived credentials, keep RDBs compact or refresh credentials via sidecar/env.
- **Single-primary Operator topology:** The initial `rudis.io/v1alpha1` Operator manages primary + replica **StatefulSets** (Kubernetes controllers for stateful pods with stable network names and persistent volumes, matching Dragonfly Operator's core model); multi-shard Redis Cluster autoscaling uses Rudis's native `CLUSTER MIGRATION` and Helm chart.

```bash
## 1. Host preflight & redacted support bundle
cargo run --release -- doctor --no-connect
cargo test --lib s3::tests
cargo test --lib doctor::tests

## 2. Rudis K8s Operator reconciler unit tests
(cd deploy/k8s/operator && go test ./...)

## 3. Full local dev stack (Rudis + MinIO + Prometheus + Grafana)
docker compose -f docker-compose.dev.yml up --build
```

---

*Previous: [Part 10: Self-Driving Operations — Hardware Auto-Configure, `AUTOTUNE`, and Cloud Gray-Failure Self-Healing](10-autotune-and-gray-failure-self-healing.md) | Next: [Part 12: Testing, Chaos Engineering, and Engineering Discipline](12-testing-chaos-and-engineering-discipline.md) | [Series Index](README.md)*

---

## Part 12: Testing, Chaos Engineering, and Engineering Discipline

*Part 12 of [How Rudis Works Internally](README.md).*

Any in-memory database can produce a flattering 5-second `memtier_benchmark` (an open-source Redis/Memcached load generator) screenshot. The hard part of database engineering is earning the right to be trusted at 3 AM: proving that a `kill -9` never loses a `WAIT 1` acknowledged write, that a replica never silently diverges after an atomic slot migration or cascading upstream switch, that a hostile **RESP** (Redis Serialization Protocol) frame cannot panic or OOM a shard, and that a routine refactor didn't quietly regress `GET` CPU time by 8%.

In this part, we walk through Rudis's **5-layer verification pyramid**, our **8-scenario live Cluster Chaos harness**, the **deep reliability bugs caught via upstream commit mining and CI**, our `staging` → `ci_nightly.sh` → `main` promotion pipeline, and how we cut local CI from **85 min to 16–20 min** and multi-arch releases from **86.8 min to 6.53 min**.

---

### 1. Why Testing an `io_uring` Thread-per-Core Database Is Uniquely Hard

Traditional single-threaded Redis has one huge testing advantage: determinism. Every command runs to completion on a single event loop in strict arrival order. Once you move to a shared-nothing, thread-per-core engine on Linux `io_uring`, four distinct classes of bugs appear that ordinary unit tests cannot see:

1. **Wire-protocol and client-SDK edge cases:** Real production clients speak **RESP2 and RESP3** (versions 2 and 3 of Redis's TCP wire format; RESP3 adds native maps, sets, and typed nulls), pipeline arbitrary commands, cache cluster topology, and run Sentinel discovery state machines.
2. **Cross-shard concurrency and timing races:** Keys are partitioned across cores; multi-key commands, intra-node slot rebalancing, and cluster migrations hop across shard mailboxes without global locks.
3. **Crash-recovery and replication durability:** Fork-less snapshots, AOF rewrites, **`PSYNC2` / `DFLY FLOW`** (Redis's partial-resync protocol and Dragonfly's parallel multi-stream full-sync protocol), and **Atomic Slot Migration (ASM)** (moving hash slots between cluster nodes without dropping writes) rely on in-process state machines and deterministic mutation encoding. Bugs here only surface under `SIGKILL`, `SIGSTOP` split-brains, or `DEBUG DIGEST` comparisons.
4. **Silent performance regressions:** At millions of `ops/s`, a single accidental heap allocation or lock acquisition on the hot path shaves 5–10% off throughput without breaking a single functional assertion.

No single test suite catches all four failure modes. Rudis stacks **five complementary verification layers** plus an active chaos harness.

---

### 2. The 5-Layer Verification Pyramid

Before the table, four testing terms worth defining up front:
- **Miri:** Rust's interpreter for catching Undefined Behavior (such as invalid memory aliasing) in `unsafe` code.
- **TCL test suite:** Redis and Valkey's official Tcl-scripted integration test suite — the industry benchmark for wire-protocol compatibility.
- **Fuzzing:** Feeding thousands of randomized or malformed inputs into parsers to catch crashes, panics, or out-of-memory bugs.
- **Chaos soak:** Long-running continuous stress tests that inject faults over hours to surface slow memory leaks and rare race conditions.

| Layer | What Runs | Deep Bugs It Caught |
|---|---|---|
| **1. Rust Unit, Dual-Driver E2E & Miri** | 811 unit tests + cross-thread & E2E suites on both `io_uring` and `epoll` + Miri on `compact.rs`/`smallhash.rs` | UB/aliasing in `unsafe` packed layouts, `io_uring` vs. `epoll` cancellation edge cases |
| **2. 89 Unmodified Redis/Valkey TCL Suites** | Data types, Lua, Functions, **ACLs** (per-user command/key permissions), eviction, `WAITAOF`, RDB/AOF, `PSYNC2`, Cluster failover, ASM | 3.50 MiB/entry `slowlog` leak (`unit/lazyfree`), `SELECTDB` leaking into ASM streams, 1 ms deadline skew |
| **3. 7-SDK Compatibility Matrix** | `redis-py 8.1`, `go-redis v9.23`, `ioredis 5.6`, `node-redis 5.5`, `valkey-glide 1.3`, `jedis 5.2`, `lettuce 6.5` × 13 scenarios | `redis-py 8` RESP3 `%N` Sentinel discovery map mismatch, `slave_for` `READONLY` expectations |
| **4. Parser Fuzzing & 24/7 Cluster Soak** | `test_fuzz_parsers` (`RESP`, `RESTORE`, RDB/AOF, JSONPath, `FT.*`, cluster bus) + 6-node soak (`soak_cluster.py`) + 1M+2R HA soak (`soak_ha.py`) | `KNN 2^63` OOM pre-allocation bug, failover races, `DEBUG DIGEST` divergence & MB/h memory-leak checks |
| **5. Automated `memtier` / CPU A/B Gate** | `scripts/check_perf_regression.py` (interleaved A/B runner vs. `origin/main` in `--cpu` mode measuring `user + sys`) | Hot-path heap allocations, lock contention, `Vec` doubling slowdowns (resolves **2–3%** regressions) |

Two disciplines keep this pyramid honest:
- **`scripts/tcl_skips/` discipline:** Every skipped upstream TCL test lives in `scripts/tcl_skips/` (our version-controlled architectural skip list) with a comment explaining the **architectural** reason it does not apply (e.g., killing a forked `BGSAVE` child when Rudis has no `fork()`). A failing test for a supported feature is never skipped.
- **CPU-time A/B with explicit `INCONCLUSIVE` verdicts:** Raw throughput can swing 10–40% CV (coefficient of variation) on a shared dev host. Measuring server CPU time (`user + sys`) across **6–24 alternating rounds** (A→B, B→A) against a **5% regression threshold** cleanly isolates 2–3% regressions, and refuses to rubber-stamp noisy runs (`INCONCLUSIVE`).

---

### 3. Active Fault Injection: The 8-Scenario Cluster Chaos Harness (`scripts/chaos_cluster.py`)

Passing compatibility suites proves functional correctness; it does not prove survival under hard crashes and WAN partitions. `scripts/chaos_cluster.py` (our live fault-injection test runner) drives a 3M+3R cluster of release binaries (`target/release/rudis`), maintaining a strict ledger of `SET` + `WAIT 1` acknowledged writes and asserting three hard invariants after every fault:
- All **16,384 slots** covered with zero gaps or overlaps (`cluster_state:ok`),
- **100% of `WAIT 1` acknowledged writes** readable with exact values (**0 lost, 0 corrupted**),
- **Zero panics / `FATAL` / `SIGSEGV`** in any node log.

| # | Scenario | Fault Injected | Outcome | Recovery (s) | Lost |
|---|---|---|---|---:|---:|
| **1** | Master `SIGKILL` Failover | `kill -9` Master 0 (450 acked keys) | Replica 3 promoted | **3.65–3.95** | 0 |
| **2** | Split-Brain Freeze & Thaw | `SIGSTOP` Master 1 for 8 s → `SIGCONT` (600 acked keys) | Replica 4 promotes; old Master 1 demotes to `slave` | — | 0 |
| **3** | Live ASM Slot Migration | Migrate slots 10923–12922 under writes (750 acked keys) | 2,000 slots migrated live | **0.38–0.42** | 0 |
| **3b** | Mid-ASM Target `SIGKILL` | `SIGKILL` importing Master 2 (4,000 keys in flight) | Replica 5 promoted; 16,384 slots intact | — | 0 |
| **4** | Maxmemory Eviction Storm | Flood 16 MiB `allkeys-lru` node (6,000 × 4 KiB) | Bounded RAM (2,508 evicted); `AUTOTUNE` alert active | — | 0 |
| **5** | Asymmetric Disconnect | `SIGSTOP` + `CLIENT KILL replica` (100 gap writes) | `PSYNC2 +CONTINUE` partial resync (`sync_full` flat) | **0.25–0.41** | 0 |
| **6** | Slow Replica Gray Failure | Stalled TCP replica under `>= 85%` master RAM | Only slow replica kicked; healthy stays online | **0.20–0.40** | 0 |
| **7** | High-RTT WAN Jitter Proxy | Zero-root `LatencyProxy` (80 ms ± 40 ms) + drop (80 keys) | Converges via `PSYNC2 +CONTINUE` | **0.41** | 0 |

The entire 8-scenario suite completes in **36 s** with zero root privileges and runs nightly in `.github/workflows/extended.yml` (`cluster_chaos`).

---

### 4. Deep Reliability Lessons from Upstream Commit Mining & CI

Systematically auditing recent production bugfixes and CVEs from Valkey and Dragonfly — alongside our own CI — surfaced four deep architectural lessons:

1. **Cascading replication resync omission (`DFLY FLOW`, inspired by Dragonfly #7913):** Rudis's `PSYNC2` path called `attach_to_new_master()` and `finish_full_resync()`, but our parallel `DFLY FLOW` path omitted both — leaving downstream sub-replicas (`M1 → R1 → R2`) with stale keys when `R1` switched to `M2`. Fixed in both `DFLY FLOW` branches with a dedicated cascading failover E2E test (`test_cascading_replication_upstream_switch_e2e`).
2. **Corrupt stream PEL validation (inspired by Valkey #4073):** A Stream's **PEL** (Pending Entries List) tracks messages delivered to consumers but not yet acknowledged. While Rudis already rejected cross-consumer shared NACKs and was immune to Valkey `CVE-2026-25243` (thanks to bounds-checked Rust slices in `src/redis_rdb.rs`, Rudis's RDB binary snapshot loader), auditing stream loading revealed it silently overwrote duplicate entry IDs within the *same* consumer's PEL. Added strict duplicate PEL rejection + unit coverage.
3. **Intra-node slot rebalance `INCR` race:** While moving a hot slot from Shard 1 to Shard 0, single-key `INCR` commands on Shard 1 could execute between `DrainSlotKeys` and `SetSlotOwner`, hitting an empty table and resetting a counter from `1,973` back to `1`. Fixed with a microsecond cross-shard client pause barrier (`set_client_pause` + `sync_slot_tables` + RAII unpause).
4. **`cross-shard-strict` pipeline fast-path bypass:** Multi-command pipelines took the squashed batch path in `src/connection/client_loop.rs` (the per-connection TCP read/write loop) without checking `cross_shard_strict()`, allowing strict-mode multi-key operations to slip past the barrier. Adding a single relaxed atomic check closed the bypass without measurable overhead.

---

### 5. Promotion Pipeline, 85→16 Min Local CI, and 86.8→6.53 Min Multi-Arch Releases

| Pipeline | Before (min) | After (min) | Gain |
|---|---:|---:|---|
| Local full CI (`scripts/ci_local.sh`) | 85 | **16–20** | **4.3×–5.3× faster** |
| Multi-arch release (`.github/workflows/release.yml`) | 86.8 | **6.53** | **13.3× faster** |

Developers never push straight to `origin/main`. Every commit moves through an automated gate (`scripts/ci_local.sh` for local pre-push and parallel lanes, `scripts/ci_nightly.sh` for nightly promotion, and `scripts/soak_continuous.sh` for 24/7 cluster soak):

```text
  Developer Commit(s)
         │
         ▼
  1. Local Pre-Push Gate: scripts/ci_local.sh --pre-push
     Per-commit: cargo fmt, clippy (both feature sets), 811 unit tests (~1 min/commit)
         │
         ▼
  git push origin staging
         ├──────────────────────────────────────────┐
         ▼                                          ▼
  2a. Nightly Cron (scripts/ci_nightly.sh)    2b. GitHub Actions CI (.github/workflows/ci.yml)
      • Build once → 5 parallel lanes in            (must pass on exact same SHA)
        Linux net/PID namespaces (~16–20 min):
        [release io_uring] [coverage epoll]
        [tcl-core] [tcl-repl] [tcl-persist-cluster]
      • Interleaved CPU A/B gate (--perf-ab)
         └──────────────────┬───────────────────────┘
                            ▼
  3. Fast-Forward Promotion: git push origin <sha>:main
                            │
                            ▼
  4. 24/7 Continuous 6-Node Cluster Soak (scripts/soak_continuous.sh)
     Back-to-back 6 h segments pinned to dedicated physical cores
```

#### Cutting Local CI from 85 min to 16–20 min (`scripts/ci_local.sh`)
- **Build-once fan-out in a `flock`-protected worktree (`target/ci-worktree`):** Compiles release binary, release E2E executables (scheduled longest-first), and `cargo-llvm-cov` coverage build once, then fans out **5 parallel lanes**.
- **Linux network + PID namespaces on disjoint physical cores:** Linux **namespaces** (`unshare`) give each parallel lane its own isolated `localhost` ports and process tree without root privileges. `netns()` (`unshare -rn`) isolates loopback ports for parallel Rust E2E binaries while keeping host PIDs distinct; `tcl_netns()` (`unshare -rnpf --mount-proc`) gives each TCL lane its own network and PID namespace so orphaned servers are reaped automatically on lane exit and cross-lane port collisions vanish.
- **Change-aware gating:** Docs-only commits skip heavy test lanes; `--perf-ab` triggers only when `src/` changes (`CI_FULL=1` overrides).

#### Cutting Multi-Arch Releases from 86.8 min to 6.53 min (`.github/workflows/release.yml`)
**QEMU user-mode emulation** translates `ARM64` instructions on an `x86_64` CPU in software — making cross-compiled `linux/arm64` Rust builds an order of magnitude slower (**86.8 min** / 1 h 26 m 49 s). Switching to **native GitHub runners** (`ubuntu-22.04` for `x86_64` and native ARM64 `ubuntu-24.04-arm`) cut the entire release pipeline to **6.53 min** (6 m 32 s):

1. **`build` (parallel, ~4.33 min):** **Fat-LTO** (whole-program Link-Time Optimization across all crates) native builds for `x86_64` and `ARM64` + `.tar.gz` and `.sha256` assets.
2. **`docker-build` + `docker-merge` (~0.75 min cached) & `helm` (0.18 min):** Native multi-arch **OCI** (Open Container Initiative standard) manifest merge on `ghcr.io` and OCI Helm chart push.
3. **`smoke-e2e` (1.05 min):** Pulls the published container image, verifies non-root UID `1000`, `SET`/`GET`, and `/healthz`/`/readyz`/`/metrics`, then boots a live **`kind`** (Kubernetes IN Docker, a lightweight local K8s cluster) cluster, runs `helm install` in **3-Pod `mode=ha`**, force-deletes the primary (`kubectl delete pod rudis-ha-0 --grace-period=0 --force`), and asserts automatic promotion with **0 lost `WAIT 1` writes**.

---

### 6. Limitations and How to Reproduce

- **WAN chaos scope:** Scenario 7's `LatencyProxy` tests TCP RTT/jitter and mid-stream drops without root; kernel-level packet reordering and ECN testing still require `tc netem` on a privileged host.
- **24/7 soak isolation:** Continuous soak requires dedicating a disjoint group of physical cores so background traffic never contaminates local `--perf-ab` measurements.

```bash
## 1. Local pre-push gate (fmt, clippy, 811 unit tests, compile all targets)
bash scripts/ci_local.sh --pre-push origin/main HEAD

## 2. Full 8-scenario live Cluster Chaos suite (~36 s, no root required)
cargo build --release --bin rudis
python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis

## 3. Adversarial parser fuzzing
bash scripts/run_fuzz_tests.sh
```

---

*Previous: [Part 11: Cloud-Native Rudis — Zero-Dependency S3, Kubernetes Operator, and One-Command DX](11-cloud-native-s3-k8s-operator-and-dx.md) | Next: [Part 13: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants](13-contributing-guide-and-codebase-map.md) | [Series Index](README.md)*

---

## Part 13: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants

*Part 13 (Series Finale) of [How Rudis Works Internally](README.md).*

Parts 1–12 covered *why* Rudis is built the way it is — from its thread-per-core `io_uring` engine, 40-byte entries, and bit-packed collections to fork-less snapshots, live cluster autoscaling, NVMe/S3 tiering, native Kafka gateway, self-driving `AUTOTUNE`, Kubernetes Operator, and 5-layer verification pyramid. This final chapter is designed to get your hands on the keyboard.

Whether you want to fix a subtle bug, implement a missing Redis or Kafka command, or shave nanoseconds off a hot path, reading a large systems codebase cold can feel intimidating. Here is the exact mental model, end-to-end command trace, full module map, 6-step wiring checklist, and five engineering invariants you need to land a clean first PR.

---

### 1. Guided Tour: The Lifecycle of a Single Command

The fastest way to understand Rudis's codebase is to follow a single request from the moment its bytes arrive on a TCP socket to the moment its reply leaves the NIC.

Imagine a client sends either a single `SET foo bar` or a pipelined `MGET k1 k2` (where `k1` lives on Shard 0 and `k2` lives on Shard 3). Here is the exact path those bytes take through `src/`:

```text
  Client TCP Socket (io_uring / epoll)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. Connection Loop  —  src/connection/client_loop.rs                │
  │    Reads raw bytes into the connection's Monoio buffer              │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 2. Zero-Copy Parser  —  src/resp.rs & src/resp/                     │
  │    Parses RESP2 / RESP3 / Memcached frames → enum Command           │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Pipeline Squasher  —  src/connection/squash.rs                   │
  │    Groups consecutive pipelined commands by target shard into       │
  │    per-shard `remote_batches` (flushes on special/blocking cmds)    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. Shard Router & Mesh  —  src/router.rs                            │
  │    Hashes key (`target_shard_and_hash`) → local fast path OR        │
  │    lock-free cross-shard mesh (`execute_remote*`, XShardWriteGuard) │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. Shard Actor & Storage  —  src/shard.rs → src/table.rs (& table/) │
  │    `ShardDb` actor processes `ShardMessage` on its pinned core      │
  │    Mutates/reads `RudisTable` / `RudisFlatTable` (zero mutexes!)    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. Durability & Replication   │  │ 6b. Compact Reply Return        │
  │     src/aof/encode.rs          │  │     64-byte `CompactResp`       │
  │     src/aof.rs, replication.rs │  │     (inline <=30 B, zero alloc) │
  │     Deterministic re-encoding  │  └─────────────────────────────────┘
  │     (`command_to_resp`)        │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 Write & Flush    │
                                      │    src/connection/resp_write.rs │
                                      │    Batched io_uring socket write│
                                      └─────────────────────────────────┘
```

1. **Socket read (`src/connection/client_loop.rs`, the per-connection TCP loop):** Each accepted TCP connection is owned by one pinned shard thread running a Monoio (`io_uring`) async task — zero cross-thread locking.
2. **Zero-copy parsing (`src/resp.rs`, `src/resp/`):** Decodes **RESP2/RESP3** (versions 2 and 3 of Redis's TCP wire protocol; RESP3 adds native maps, sets, doubles, and typed nulls) or Memcached frames directly into `enum Command` variants, slicing `Bytes` views over the read buffer.
3. **Pipeline squashing (`src/connection/squash.rs`):** When a client **pipelines** (sends multiple commands back-to-back without waiting for each reply), the squasher checks barrier commands (`is_special_pipeline_cmd` for `MULTI`/`EXEC`, `BLPOP`, `SUBSCRIBE`, `SELECT`, `WAIT`) and folds normal commands into per-shard `remote_batches`.
4. **Routing (`src/router.rs`, Rudis's `Router` and shard mesh, plus `src/connection/cmd_meta.rs`):** Extracts key(s), computes hash and owning shard (`target_shard_and_hash`), and either executes locally or dispatches across the lock-free shard mesh (`execute_remote*`) using `XShardWriteGuard` (a cross-shard write barrier backed by striped **seqlocks** — lock-free sequence counters that let readers detect concurrent writes and retry without taking a mutex).
5. **Shard execution & storage (`src/shard.rs` → `src/table.rs`, `src/table/`):** Each core's `ShardDb` (the per-core shard actor owning one partition of keys) owns its `RudisFlatTable` (Rudis's flat DashTable hash table) exclusively — no `Mutex`, no `RwLock`, no false sharing.
6. **Deterministic AOF & replication (`src/aof/encode.rs`, `src/aof.rs`, `src/replication.rs`):** Re-encodes every mutation via `command_to_resp` (the deterministic wire re-encoder) before appending to **AOF** (Append-Only File durability log) and shipping to replicas.
7. **Compact reply & batched write (`CompactResp` → `src/connection/resp_write.rs`):** Returns replies up to 30 bytes inline in a 64-byte `CompactResp` (the fixed-size inline reply envelope), then flushes the entire pipeline batch in one `io_uring` write.

---

### 2. Module Map: Navigating `src/` and `deploy/`

| Module(s) | Responsibility | Typical PRs |
|---|---|---|
| `src/main.rs`, `src/server.rs` | CLI parsing, shard thread pinning, `io_uring`/epoll boot, cron ticks, `SIGHUP` TLS reload | Startup flags or background maintenance |
| `src/autoconfig.rs`, `src/autotune.rs`, `src/timeseries.rs` | Hardware auto-config (SMT/NUMA/IRQ/cgroup), closed-loop `AUTOTUNE`, `TS.*` self-metrics, gray-failure safeguards | Topology probes, tuning heuristics, alerts |
| `src/config.rs`, `src/connection/config.rs` | `rudis.conf` parsing, `CONFIG GET/SET/REWRITE`, `CONFIG_SET_DIRECTIVES` | Adding or fixing a config knob |
| `src/resp.rs`, `src/resp/` | Zero-copy RESP2/RESP3/Memcached parser (`spec.rs`, `parse/`) & `enum Command` | Adding a command variant or flags |
| `src/command_info.rs`, `src/command_docs.rs`, `src/connection/cmd_meta.rs` | `COMMAND` / `INFO` / `DOCS` metadata, key extraction (`cmd_single_key`, `for_each_cmd_key`) | Registering metadata & key specs |
| `src/connection/client_loop.rs`, `squash.rs`, `resp_write.rs` | Socket loop, pipeline squashing (`remote_batches`), RESP2/RESP3 reply encoding | Batching fast paths, RESP3 framing |
| `src/router.rs`, `src/block.rs` | Key hashing, cross-shard mesh (`execute_remote*`), 1,024-stripe seqlocks, zero-spin `BlockHub` (waiter registry for blocking commands like `BLPOP`) | Multi-key or blocking orchestration |
| `src/shard.rs` | Per-shard actor loop (`ShardDb`, `ShardMessage`), 64-byte `CompactResp`, command dispatch | Wiring a `Command` into shard execution |
| `src/table.rs`, `src/table/`, `src/compact.rs`, `src/smallhash.rs`, `src/packed*.rs`, `src/zindex.rs` | `RudisFlatTable` (DashTable), `CompactKey` (24 B), `CompactStr` (16 B), packed collections (`SmallHash`, `PackedHash`, `PackedList`, `PackedSet`, `PackedZSet`, `ZIndex`) | Data-structure commands, TTLs, memory layout |
| `src/aof.rs`, `src/aof/encode.rs`, `src/redis_rdb.rs` | **RDB** v11 binary snapshot save/load, streaming RDB demuxer, AOF persistence, deterministic `command_to_resp` | Any new mutating command or RDB/AOF change |
| `src/replication.rs` | `PSYNC2`, parallel `DFLY FLOW` full sync, dual-channel replication, `RdbSpool` (`memfd_create`), `WAIT`/`WAITAOF` | Replication protocol or failover sync |
| `src/cluster.rs`, `src/asm.rs` | Gossip, `CLUSTER *`, `MOVED`/`ASK`, ASM (`CLUSTER MIGRATION`), built-in Sentinel HA | Cluster commands & HA |
| `src/pubsub.rs`, `src/kafka/mod.rs`, `src/kafka/protocol.rs` | Striped-bitmask Pub/Sub & `SPUBLISH`, native Kafka wire gateway (`--kafka-port 9092`), RecordBatch v2 + CRC32C, Consumer Groups | Messaging, Kafka APIs, Stream interop |
| `src/tiering.rs`, `src/s3.rs` | Per-shard `O_DIRECT` NVMe tiering (`ShardTierManager`), chunked Stream/Kafka offload, zero-dep AWS SigV4 S3 client (4-worker pool, RDB restore/backup, chunk archival) | Tiered storage, S3 object storage |
| `src/search.rs`, `src/vector.rs`, `src/scripting.rs`, `src/acl.rs`, `src/telemetry.rs` | Native `FT.*` / **HNSW** (graph vector index) / **PQ** (Product Quantization) / `SEMANTIC.*`, Lua 5.4 VM & **VLL** (Very Lightweight Locking), **ACL** (per-user permissions), `/metrics` & `/healthz`/`/readyz` | Search, vector AI, Lua, security, HTTP |
| `src/doctor.rs` | `rudis doctor` (host/live preflight check) & redacted `rudis support-bundle` (diagnostic exporter) | Diagnostics and developer UX |
| `deploy/k8s/operator/` | Go Kubernetes Operator (`rudis.io/v1alpha1`, `kind: Rudis` **CRD**) with highest-offset `REPLICAOF` failover & `io_uring` seccomp | K8s CRD, reconciler, **RBAC** (role permissions) |

---

### 3. Walkthrough: Adding a Redis Command End-to-End

Every new command touches the same **six checkpoints** in order:

1. **Parse the Wire Command (`src/resp.rs` & `src/resp/`):** Add a variant to `enum Command` and wire parsing in `parse_command` / `build_command`. Validate arity and argument types up front using Redis's exact error prefixes (`ERR wrong number of arguments for '<cmd>' command`, `ERR value is not an integer or out of range`), which official **TCL test suites** (Redis/Valkey's Tcl-scripted compatibility tests) and SDKs assert verbatim.
2. **Register Metadata, Key Specs, and ACLs (`src/connection/cmd_meta.rs`, `src/command_info.rs`, `src/acl_categories.rs`):** Add your variant to `cmd_single_key` / `cmd_primary_key` / `for_each_cmd_key` for shard routing and per-key **ACL** (Access Control List) checks. Because `command_info.rs` dynamically probes `crate::resp::build_command`, standard upstream commands automatically surface in `COMMAND`, `COMMAND INFO`, `COMMAND DOCS`, and ACL categories — verify flags (`readonly`, `write`, `fast`, `noscript`).
3. **Route and Execute (`src/connection/`, `src/router.rs`, `src/shard.rs`, `src/table.rs`):**
   - *Single-key:* Route via `target_shard_and_hash(key)`, dispatch through `ShardDb`, implement logic on `RudisTable` / `src/table/<type>.rs`, and check `is_special_pipeline_cmd` in `squash.rs`.
   - *Key-less server/cluster command:* Handle directly in `src/connection/command.rs` / `local_command.rs` or `src/cluster.rs`.
   - *Multi-key:* Respect `cross-shard-strict` (`docs/differences.md`) and batch per shard via `execute_remote_many` or `squash.rs`.
4. **Encode Mutations Deterministically (`src/aof/encode.rs`):** **Rudis has no generic fallback serializer for AOF or replication.** Every mutating command must have an explicit arm in `command_to_resp` encoding its deterministic effect (e.g., absolute `PEXPIREAT <ms>` instead of relative `EX 10`, `SREM` instead of random `SPOP`).
5. **Respect RESP2 vs. RESP3 (`src/connection/resp_write.rs`):** Check `CURRENT_CLIENT_RESP3` whenever returning maps (`%N`), sets (`~N`), doubles (`,`), or nulls (`_\r\n` vs. `$-1\r\n`).
6. **Test at the Right Layer:** Add unit tests in `<module>/tests.rs`, an E2E TCP test in `tests/e2e_*.rs`, and run the matching upstream Redis TCL suite against your release build.

---

### 4. Five Engineering Invariants That Reviewers Enforce

1. **Never block a Monoio shard event loop.** Every shard thread multiplexes hundreds or thousands of connections on one `io_uring`/epoll loop. Calling `std::thread::sleep`, blocking `std::net` I/O, or synchronous disk I/O inside a shard task stalls every client on that core. Use `monoio::time::sleep` and async I/O (or a dedicated background worker pool like `src/s3.rs`).
2. **Document every `unsafe` block with `// SAFETY:`.** `#![deny(clippy::undocumented_unsafe_blocks)]` is enabled crate-wide. Changes to `src/compact.rs` or `src/smallhash.rs` must pass `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh` (**Miri** is Rust's interpreter for detecting Undefined Behavior in `unsafe` code).
3. **Protect compile-time struct sizes.** `RudisEntry == 40 B`, `RudisValue == 16 B`, `CompactKey == 24 B`, and `CompactResp == 64 B` (the core in-memory key/value/reply structs) are enforced by compile-time assertions. Adding 8 bytes to `RudisEntry` adds **+80 MB** across 10M keys; pushing `CompactResp` past 64 bytes spills a second **CPU cache line** (the 64-byte chunk a CPU fetches from RAM into L1/L2 cache at once) on every cross-shard reply.
4. **Never hide a real bug in `scripts/tcl_skips/`.** Skip entries in `scripts/tcl_skips/` (our architectural TCL skip list) are strictly reserved for documented architectural differences with an explicit comment.
5. **One logical change per commit, Conventional Commit headers.** Using **Conventional Commits** (prefixes like `feat:`, `fix:`, `perf:`) alongside `scripts/ci_local.sh --pre-push` (which validates every commit individually) keeps `git bisect` fast and clean.

---

### 5. Your Local Dev & Verification Loop

Work from the fastest feedback loop outward:

```bash
## 1. Fast inner loop (~10 s: formatting, clippy, 811 unit tests)
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

## 2. Targeted E2E TCP tests
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

## 3. Single official Redis TCL suite against release build
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

## 4. Exact pre-push gate before opening a PR
bash scripts/ci_local.sh --pre-push origin/main HEAD

## 5. K8s Operator Go unit tests (if touching deploy/k8s/operator/)
(cd deploy/k8s/operator && go test ./...)
```

> **Tip:** `e2e_*` binaries bind fixed local ports within a single binary, so pass `--test-threads=1` when running them directly via `cargo test`. `scripts/ci_local.sh` wraps each binary in its own **Linux network namespace** (`unshare -rn`, giving each process an isolated `localhost` port space) so multiple binaries run in parallel safely.

Ready to pick up your first issue? Browse [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) and [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) on GitHub — every PR automatically runs the pre-review checks and CI pipeline.

---

*Previous: [Part 12: Testing, Chaos Engineering, and Engineering Discipline](12-testing-chaos-and-engineering-discipline.md) | [Series Index](README.md)*
