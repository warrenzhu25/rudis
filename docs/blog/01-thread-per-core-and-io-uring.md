> **Language:** **English** | [中文](zh-CN/01-thread-per-core-and-io-uring.md)

# Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh

*Part 1 of [How Rudis Works Internally](README.md).*

---

## 1. Background: The Single-Thread Ceiling and Three Ways to Use 16 Cores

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

## 2. Architecture & Data Structures: Inside a Single Rudis Core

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

### 2.1 Coordinator-Free Ingress with `SO_REUSEPORT`

Instead of a central acceptor thread handing file descriptors over a queue (a bottleneck and wakeup
jitter source under connection storms), every core binds its own TCP listening socket on port `6379`
using **`SO_REUSEPORT`** — a Linux socket option that lets multiple threads bind the same port and
delegates load balancing to the kernel (it also shares a Unix domain socket listener when
`--unixsocket` is configured, using `/proc/self/fd` when paths exceed `SUN_LEN`). The Linux kernel
hashes each connection's 4-tuple (source/destination IP and port) and wakes the owning core's
`accept` loop directly.

### 2.2 `io_uring` + Monoio: Compile-Time Shared-Nothing Isolation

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

### 2.3 The Lock-Free SPSC Ring Mesh & Carry-the-Hash Routing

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

## 3. Bottlenecks & Optimizations: Defeating the Cross-Shard Tax

On a 16-core server, **15 out of every 16** single-key commands arrive on the wrong core. If a
client sends a 16-command pipeline in one TCP packet and the server dispatches each command across
the mesh sequentially, the ingress core pays 15 sequential cross-core round trips, 15 wakeups, and
15 cache-line bounces — running slower than single-threaded Valkey.

Rudis eliminates this cross-shard tax through two complementary hot paths: **pipeline squashing**
(`src/connection/squash.rs`, which merges a batch of pipelined commands into one message per target
shard) and **zero-copy standalone scatter-gather** (`src/router.rs`, which writes remote replies
directly into the caller's final slots without intermediate copies).

### 3.1 Pipeline Squashing: Collapsing Mixed Batches Into One Parallel Fan-Out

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

### 3.2 Standalone Scatter-Gather: Five Compounding Hot-Path Details (`src/router.rs`)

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

## 4. Deep Engineering Lessons

### Lesson 1: Rescuing a −98% Cross-Shard `MSET` Collapse with a 4-Atomic Dekker Seqlock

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

### Lesson 2: The `BytesMut::split_to` 984 KiB Connection Retention Trap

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

## 5. Benchmarks, Honest Trade-Offs & Reproduction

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

### Honest Trade-Offs: Where Rudis Still Loses

1. **8 cores, unpipelined `SET` and 10-key `DEL`:** Valkey 9.2 edges out Rudis. Without enough cores
   to saturate Valkey's single execution thread — and without pipelining to amortize cross-shard
   hops — Valkey's zero-hop architecture wins.
2. **8 cores, 64 KiB–256 KiB `SET` (0.82x–0.88x of Valkey):** When a 128 KiB payload arrives on Core
   0 for a key owned by Core 5, Core 0 allocates the `Bytes` buffer from Core 0's jemalloc arena,
   and Core 5 later frees it on overwrite — paying a cross-thread jemalloc `free` on 7/8 writes. At
   **4 MiB** payloads (e.g., vLLM KV-cache blocks), raw memory bandwidth dominates and Rudis
   overtakes Valkey (**5.26 GB/s vs. 5.03 GB/s, 1.05x**).

### Reproduce Yourself

```bash
cargo build --release
python3 scripts/benchmark_multicore_suite.py
```

---

*[Back to Series Index](README.md) · Next: [Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md)*
