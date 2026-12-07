> **Language:** **English** | [中文](zh-CN/how-rudis-works-internally-full.md)

# How Rudis Works Internally (Complete Edition)

*All 8 parts merged into a single document. For individual chapters, see [README.md](README.md).*

---

# Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh


Suppose you rent a 32-physical-core Linux VM, pin a Redis-compatible server to 16 physical cores, and
point `memtier_benchmark` at it from the other 16 cores with 64 connections and a pipeline depth of
16. If the server is Valkey 9.2 with `--io-threads 16`, something revealing happens: `GET` scales
respectably to 1.31 million ops/sec, but `SET` hits a wall at **563,486 ops/sec**. Fifteen cores
are busy reading sockets, parsing RESP frames, and formatting replies, yet every single mutation
still queues behind one command-execution thread.

That single-thread ceiling is the oldest architectural tension in the Redis ecosystem. Redis's
single-threaded event loop is not an accident — it is the very reason multi-key commands (`MGET`,
`MSET`, `MULTI/EXEC`, Lua scripts) are effortlessly atomic. When only one thread ever touches the
hash table, there is simply nobody else running to observe a half-finished state or race on a
pointer.

The trouble begins the moment you want to use 16, 32, or 64 cores for command execution as well as
networking. Once multiple cores execute commands concurrently, you are forced to choose between two
fundamentally different worlds:

1. **Shared-state with locks:** Keep one giant hash table in shared memory and protect buckets or
   partitions with mutexes or read-write locks.
2. **Shared-nothing (thread-per-core):** Partition the keyspace so that each CPU core exclusively
   owns its own slice of data, and cores coordinate only by passing messages.

Why doesn't the first option scale well for an in-memory key-value store? The answer lives in the
CPU cache hierarchy. On a modern server CPU, each physical core has its own private L1 and L2
caches, and memory is moved between cores in 64-byte chunks called **cache lines**. Whenever two
cores try to acquire the same lock — or even increment the same atomic counter — the hardware cache
coherence protocol (MESI/MOESI) has to invalidate that cache line in every other core's L1 cache
and transfer exclusive ownership across the inter-core interconnect. A local L1 cache hit takes
roughly a nanosecond; bouncing a contested cache line across cores on a modern multi-core server CPU
takes tens of nanoseconds and stalls the pipeline. For an operation like `GET` or `SET` whose
actual hash-table lookup takes only a few dozen nanoseconds, lock contention and cache-line
bouncing quickly cost more than the database work itself.

Rudis chooses the second world: a **shared-nothing, thread-per-core architecture** written in Rust
on top of Linux `io_uring`, inspired by Seastar and Dragonfly, while preserving wire-level
compatibility with standard Redis protocols (`RESP2`/`RESP3`, `PSYNC2`, and Redis Cluster).

In this first part of the series, we will build up the full picture from first principles:
- How Rudis compares to Valkey 9.2 and Dragonfly v2.1 at the architectural level.
- How a single Rudis core boots, why `io_uring` matters compared to `epoll`, and how Rust's type
  system enforces shared-nothing isolation at compile time.
- How **pipeline squashing** defeats the cross-core tax by collapsing an entire batch of mixed
  commands (including `MGET` and `DEL`) into one parallel fan-out.
- How a **4-atomic optimistic seqlock** rescued us from a **−98% `MSET` throughput collapse** while
  keeping snapshot isolation intact.
- Why Rudis beats Dragonfly v2.1 by **+141.2%** on pipelined 10-key `MGET` — and an honest look at
  the exact workloads where Rudis still loses to Valkey.

---

## Three Ways to Use 16 Cores

Before diving into Rudis's code, it helps to put the three main multicore designs in the Redis
ecosystem side by side. Each one makes a deliberate bet about what is expensive on modern multicore
hardware and how much protocol compatibility it is willing to trade for speed.

| Dimension | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **Execution model** | 1 command thread + N I/O threads | Shared-nothing C++ fibers (Helio) on `io_uring` | Shared-nothing Rust async tasks (Monoio) on `io_uring` |
| **Connection balancing** | Main thread `accept()` → round-robin to I/O threads | Per-thread `SO_REUSEPORT` | Per-core `SO_REUSEPORT` (kernel 4-tuple hash) |
| **Cross-shard RPC** | None (one thread owns the whole keyspace) | Proactor fiber messages + VLL locking | Lock-free per-core-pair SPSC ring mesh + `remote_batches` squashing |
| **Cross-shard `MGET`/`MSET`** | Trivial (single-threaded) | VLL locks across touched shards | Optimistic 4-atomic seqlock (`XShardWriteGuard`) with VLL fallback |
| **Replication wire** | Single-conn `PSYNC` + dual-channel | Custom per-shard `DFLY FLOW` | Standard Redis `PSYNC2` + dual-channel (+ master-side `DFLY FLOW`) |

**Valkey 9.2** bets on simplicity and zero cross-core coordination. Its `--io-threads` offload the
CPU cost of socket reads, RESP parsing, and reply serialization, which helps read-heavy workloads
significantly. Because one main thread still owns the entire dictionary, Valkey never pays an
inter-core hop — which is a real advantage when your workload fits inside one core's command
budget. The ceiling shows up as soon as write throughput saturates that single execution thread.

**Dragonfly v2.1** bets on a shared-nothing C++ fiber runtime (Helio) over `io_uring`, coordinating
multi-key operations with **Very Lightweight Locking (VLL)** and replacing Redis's single-stream
replication with a custom per-shard `DFLY FLOW` protocol.

**Rudis** makes a third bet: shared-nothing Rust async tasks on `io_uring`, aggressive per-shard
pipeline squashing so multi-command batches pay at most one parallel fan-out, an optimistic
lock-free fast path for cross-shard `MSET` and `MGET`, and wire-level compatibility with standard
Redis `PSYNC2` and Cluster tooling (plus master-side `DFLY FLOW` support).

---

## Inside a Single Rudis Core

When Rudis starts (`src/server.rs`), it spawns `N` worker OS threads (`--threads`, defaulting to
`min(available_cores, 8)`) and pins thread `i` to physical core `i`. Pinning matters: if the OS
scheduler migrates a worker thread from Core 2 to Core 9, all of its hot hash-table metadata and
recent keys sitting in Core 2's L1/L2 caches instantly go cold. By pinning each worker to a
dedicated core, every core becomes a self-contained mini-database with its own event loop, its own
listening socket, and its own disjoint slice of the keyspace.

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

Four design choices make this per-core engine both fast and unusually clean in Rust.

### 1. Coordinator-Free Ingress with `SO_REUSEPORT`

In a traditional multithreaded server, a single acceptor thread calls `accept()` in a loop and
hands new file descriptors off to worker threads over a queue. Under connection storms, that
central acceptor becomes both a bottleneck and a source of cross-core wakeup jitter.

In Rudis, every core binds its own TCP listening socket on port `6379` with the Linux
`SO_REUSEPORT` socket option enabled (and when `--unixsocket` is configured, shares a Unix domain
socket listener — using Linux `/proc/self/fd` binding when socket paths exceed `SUN_LEN`). When a
new TCP connection arrives, the Linux kernel hashes the packet's 4-tuple (source IP, source port,
destination IP, destination port) and wakes the owning core's `accept` loop directly. There is no
central acceptor thread anywhere in the process.

### 2. Why `io_uring` Instead of `epoll` — and Why Monoio Instead of Tokio

Most Linux network servers are built on `epoll`, which uses a **readiness** model: you call
`epoll_wait()` to ask the kernel which sockets are readable or writable, and then you issue a
separate `read()` or `write()` system call for each ready socket. Every system call switches the
CPU from user space into kernel space and back (paying context-switch and speculative-execution
mitigation costs). At millions of operations per second across dozens of connections, syscall
overhead shows up prominently in CPU profiles.

Linux **`io_uring`** flips this to a **completion** model built around two lock-free ring buffers
mapped directly into shared memory between user space and the kernel:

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

Instead of calling `read()` and `write()` one socket at a time, a Rudis core batches multiple
Submission Queue Entries (SQEs) into the shared Submission Queue (SQ), kicks the kernel once with
`io_uring_enter`, and harvests completed results from the Completion Queue (CQ) in user space.

Just as important is *how* Rudis drives `io_uring` in Rust. Most Rust async servers use **Tokio**,
a work-stealing multithreaded runtime. Because Tokio may migrate any async task from one OS thread
to another at any `.await` point, Tokio requires every future and every captured state object to
implement `Send + 'static`. That forces shared state into `Arc<Mutex<...>>` or `Arc<RwLock<...>>`,
putting atomic reference counts and locks back onto the hot path.

Rudis uses **Monoio**, a strictly thread-per-core `io_uring` runtime. Every client connection is
spawned as a `!Send` task via `monoio::spawn` and is guaranteed to live and die on the exact core
that accepted it. Because `LocalDb` is wrapped in `Rc<RefCell<LocalDb>>` instead of
`Arc<RwLock<...>>`, **the Rust compiler statically forbids any other core from touching Shard `i`'s
hash table, NVMe tier file (`TierManager`), or Pub/Sub table**. Shared-nothing isolation is not a
team convention enforced by code review — it is a compile-time invariant. The hot path executes
with zero atomics, zero mutexes, and zero risk of a data race.

What if the deployment environment does not support `io_uring`? For example, Docker's default
seccomp profile blocks the `io_uring_setup` syscall with `EPERM`, and older Linux kernels lack
recent `io_uring` features. At startup, Rudis probes `io_uring` once; if setup fails, every core
transparently falls back to Monoio's legacy `epoll` driver and prints an explicit notice in the
startup banner. That fallback is continuously tested in CI by injecting `EPERM` into
`io_uring_setup`, and it runs live on every release inside our Docker smoke test.

### 3. The Lock-Free SPSC Ring Mesh

If each core owns its own disjoint slice of the keyspace, how do cores talk when a client connected
to Core 0 sends a command for a key owned by Core 5?

Between every ordered pair of cores `(src, dst)`, Rudis allocates a dedicated **Single-Producer,
Single-Consumer (SPSC) lock-free ring buffer**. Unlike a multi-producer queue (which requires
expensive atomic compare-and-swap loops under contention), an SPSC ring has only one writer
updating the tail index and one reader updating the head index. In the uncontended case, pushing or
popping a message is just a plain memory write followed by a `Release`/`Acquire` index update.

### 4. Hash Once, Carry the Hash Across the Mesh

When Core 0 parses a command targeting `key`, it calls `Router::target_shard_and_hash(key)`. This
computes a single 64-bit hash `h` (honoring Redis Cluster `{hash_tag}` braces when present, so keys
sharing a hash tag always land on the same shard) and maps it to `target = shard_for_hash(h)`.

- Roughly `1/N` of the time, `target == 0`. Core 0 borrows its thread-local `RefCell<LocalDb>` and
  executes the command synchronously in nanoseconds, touching zero channels.
- The other `(N-1)/N` of the time, Core 0 pushes `(slot, key_hash, Command)` into its SPSC ring to
  Core `target` and awaits a 64-byte stack-allocated `CompactResp` reply.

Carrying `key_hash` inside the message is a small detail with a real payoff: when the owning shard
receives the message, it jumps straight into its SIMD hash-table probe without hashing the key
bytes a second time.

---

## The Cross-Shard Tax — and How Pipeline Squashing Defeats It

Now we hit the central challenge of every shared-nothing database.

On a 16-core server, **15 out of every 16** single-key commands arrive on the wrong core — the TCP
connection happens to be pinned to Core 0, while the target key belongs to one of the other 15
cores.

In real Redis deployments, high-throughput clients use **pipelining**: instead of sending one
command and waiting for the network round trip before sending the next, the client writes a burst
of 8, 16, or 64 commands into the TCP socket back-to-back and reads all replies together.

Think about what happens if a client sends a 16-command pipeline in one TCP packet and a naive
thread-per-core server dispatches each command across the mesh one by one:

- Command 0 hops to Core 7 → Core 0 waits for reply.
- Command 1 hops to Core 3 → Core 0 waits for reply.
- Command 2 hops to Core 11 → Core 0 waits for reply.
- ...and so on, 15 times.

The ingress core would pay 15 sequential cross-core round trips, 15 channel wakeups, 15 cache-line
bounces, and 15 async poll cycles. That naive design would be slower than single-threaded Valkey.

Rudis defeats the cross-shard tax inside `src/connection/client_loop.rs` and
`src/connection/squash.rs` by turning every socket read into **one batched, parallel fan-out** —
a technique we call **pipeline squashing**.

### Walking Through a Real 5-Command Mixed Pipeline

Suppose a client connected to Core 0 sends the following 5 commands in a single TCP packet:

```text
[0] SET user:101 "alice"       -> owns Shard 3
[1] MGET k:a k:b k:c           -> k:a on Shard 3, k:b on Shard 1, k:c on Shard 0
[2] DEL tmp:1 tmp:2            -> tmp:1 on Shard 1, tmp:2 on Shard 3
[3] GET user:101               -> owns Shard 3
[4] INCR hits                  -> owns Shard 0
```

Notice how nasty this batch is: it mixes single-key reads, single-key writes, multi-key reads
(`MGET`), multi-key deletes (`DEL`), local keys, remote keys, and a **read-after-write dependency**
(`GET user:101` right after `SET user:101 "alice"`).

Here is how Rudis executes all five commands in a single parallel round trip:

**Step 1 — Drain and parse the socket buffer.** `client_loop.rs` drains everything currently
buffered in the socket up to `MAX_DRAIN_BATCH_CMDS` (`1024` commands) and `MAX_DRAIN_BATCH_BYTES`
(`1 MiB`), parsing all five commands in one pass. As long as the batch contains no transaction,
blocking, or control commands (`!has_special`), it enters `try_squash_pipeline`.

**Step 2 — Linearly classify and fold into per-shard batches.** `squash.rs` allocates a
`responses: Vec<CompactResp>` array (initially 5 slots, one per client command) and maintains one
reusable `remote_batches[target_shard]` vector per peer shard. Then it walks the five commands once:

1. **`[0] SET user:101 "alice"`** targets Shard 3 (remote). Instead of sending it immediately, Core
   0 appends `(slot=0, hash, Command::Set { ... })` to `remote_batches[3]` and marks Shard 3 dirty.
2. **`[1] MGET k:a k:b k:c`** spans three shards. Rather than running a separate cross-shard RPC,
   `squash.rs` **folds it into the exact same batch**. It extends `responses[]` with three scratch
   slots (`5, 6, 7`) and records `(orig_idx=1, start=5, len=3)` in `folded_mgets`. Because `k:c`
   lives locally on Core 0, Core 0 reads it immediately from `local_db` into `responses[7]`. The
   other two keys become ordinary `Command::Get` entries pushed onto `remote_batches[3]` (slot 5)
   and `remote_batches[1]` (slot 6).
3. **`[2] DEL tmp:1 tmp:2`** uses the same folding trick: two scratch slots (`8, 9`) are appended to
   `responses[]`, `(orig_idx=2, start=8, len=2)` is pushed to `folded_int_sums`, and single-key
   `Del` entries land in `remote_batches[1]` (slot 8) and `remote_batches[3]` (slot 9).
4. **`[3] GET user:101`** targets Shard 3, so it appends `(slot=3, hash, Command::Get)` to
   `remote_batches[3]` — right behind `[0] SET user:101`.
5. **`[4] INCR hits`** targets Core 0 itself, so it executes inline right into `responses[4]`.

Visually, the entire 5-command pipeline has been reorganized like this before a single message
leaves Core 0:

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

**Step 3 — One parallel fan-out.** At the end of the loop, Core 0 calls `flush_remote_batches`:
**exactly two messages** leave Core 0 in parallel — one batched `ShardMessage` to Shard 1 (carrying
2 commands) and one batched `ShardMessage` to Shard 3 (carrying 4 commands).

Pause and notice why `[3] GET user:101` is guaranteed to observe `"alice"` from `[0] SET user:101`
without inserting any barrier flush between them: because both commands target the same key, they
always map to the same shard (Shard 3), and every per-shard SPSC ring is **strictly FIFO**. Shard 3
executes the four entries in `remote_batches[3]` in exact arrival order.

**Step 4 — Stitch folded replies and write once.** When Shard 1 and Shard 3 reply, Core 0 stitches
`folded_mgets` (`responses[5..8]`) into a single RESP array at `responses[1]`, sums
`folded_int_sums` (`responses[8..10]`) into an integer reply at `responses[2]`, serializes
`responses[0..5]` into one contiguous output buffer, and issues a single `io_uring` `write_all`.

Five commands spanning three CPU cores — including two multi-key commands — completed in **one
parallel cross-core round trip and one socket write**. That folding machinery is the primary reason
Rudis reaches **1,021,404 ops/sec on 10-key `MGET`** (+141.2% over Dragonfly v2.1 and +189% over
Valkey 9.2) and **851,234 ops/sec on 10-key `DEL`** (+111.1% over Dragonfly v2.1) on 16 cores.

---

## Rescuing a −98% Collapse: The 4-Atomic Cross-Shard Seqlock

Pipeline squashing handles fast-path batches, but standalone cross-shard `MSET` and `MGET` carry an
additional semantic requirement from Redis: **snapshot isolation**.

Consider what happens without coordination:
- Client A runs `MSET k1 new1 k2 new2`, where `k1` lives on Shard 0 and `k2` lives on Shard 1.
- At the exact same moment, Client B runs `MGET k1 k2`.

Because Shard 0 and Shard 1 execute concurrently, Client B's `GET k1` might land *after* Client A's
write on Shard 0, while Client B's `GET k2` lands *before* Client A's write on Shard 1. Client B
would observe `(new1, old2)` — a **torn read** of a state that never existed in Redis.

### Why Locking Every Touched Shard Collapsed Throughput by 98%

Our first implementation solved torn reads using Dragonfly-style **VLL (Very Lightweight Locking)**:
before executing a cross-shard `MGET` or `MSET`, the coordinator acquired lightweight intent locks on
every shard touched by the command.

It was 100% correct — and a performance catastrophe. Under concurrent 10-key `MSET` traffic on a
16-core machine, each `MSET` touches roughly half or more of the shards in the server. Two random
10-key `MSET`s almost always overlap on at least one shard, so every `MSET` serialized behind every
other `MSET`. Instead of scaling with core count, throughput **dropped by 98%**.

### The Insight: Optimistic Seqlock + VLL Fallback

The insight that rescued us (`src/router.rs:456-520`) comes from asking a simpler question: *who
actually needs to serialize against whom?*

Two concurrent `MSET`s from different clients on disjoint keys do **not** need to serialize against
each other at all (and Redis gives no ordering guarantee between two unsynchronized concurrent
writes anyway). The only invariant we must protect is that an `MGET` never returns a torn read when
a cross-shard `MSET` overlapped with its execution.

In systems programming, "let writers run freely, and let readers detect whether a write overlapped
with their read" is the textbook definition of an **optimistic seqlock**. A reader reads a version
counter (epoch) before and after reading the data; if the epoch did not change and no writer was
active, the read is guaranteed to be a clean snapshot.

Pure seqlocks have one classic weakness: under a relentless storm of writers, a reader can fail the
epoch check over and over and **starve**. So Rudis pairs the optimistic seqlock with a VLL fallback
after `XSHARD_READ_ATTEMPTS` (`3`) failed attempts.

Here is the actual 4-atomic protocol in `src/router.rs`:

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

### Why the Order of Those First Two Lines Is Critical

Look closely at the first two lines of `lock_free()`. Reversing them would introduce a subtle
concurrency bug that only triggers under heavy load.

- A **writer** entering `lock_free()` *first* increments `XSHARD_LOCKFREE_WRITERS` with `SeqCst`
  and *then* loads `XSHARD_LOCKED_READERS` with `SeqCst`.
- A **reader** falling back to locks (`XShardLockedRead::begin()`) performs the exact mirror image:
  it *first* increments `XSHARD_LOCKED_READERS` with `SeqCst` and *then* spins/waits while
  `XSHARD_LOCKFREE_WRITERS > 0` (yielding via `monoio::time::sleep` for 20 µs per iteration so it
  never blocks its core's `io_uring` reactor).

```text
Writer (lock_free)                       Reader (XShardLockedRead::begin)
──────────────────                       ────────────────────────────────
1. XSHARD_LOCKFREE_WRITERS += 1 (SeqCst) 1. XSHARD_LOCKED_READERS += 1 (SeqCst)
2. load XSHARD_LOCKED_READERS   (SeqCst) 2. load XSHARD_LOCKFREE_WRITERS (SeqCst)

Dekker guarantee: at least one side MUST see the other's increment!
  • If writer sees LOCKED_READERS > 0  ──► writer backs off to VLL locks
  • If reader sees LOCKFREE_WRITERS > 0 ──► reader waits until writer drops guard
```

This is a classic **Dekker store-then-load** memory-ordering pattern. Because `SeqCst` establishes
a single total order across all sequentially consistent operations, it is mathematically impossible
for *both* loads to observe `0`. Either the writer sees `XSHARD_LOCKED_READERS > 0` and immediately
backs off to VLL locks, or the reader sees `XSHARD_LOCKFREE_WRITERS > 0` and waits for that
in-flight writer to finish and drop its guard before proceeding.

In the steady state, `XSHARD_LOCKED_READERS` is `0`:
- **Concurrent `MSET`s** call `lock_free()`, bump `XSHARD_EPOCH` on entry and again on `Drop`, and
  execute across shards with **zero locks**, scaling linearly with core count.
- **Concurrent `MGET`s** snapshot `(XSHARD_EPOCH, XSHARD_WRITERS)` before and after their parallel
  shard fetch. If `writers_before == 0` and `epoch_before == epoch_after`, no cross-shard write
  overlapped — the reader finishes in one round trip with zero locks.
- **Under heavy write contention**, only if a reader loses the race `XSHARD_READ_ATTEMPTS` (3)
  times in a row does it enter `XShardLockedRead::begin()`, drain in-flight lock-free writers, and
  acquire VLL locks in canonical shard-ID order (preventing deadlocks) for that single read.

---

## Inside `MGET` and `MSET`: Why Rudis Beats Dragonfly by +141%

On 16 cores, `MGET 10 random keys, pipeline 8` is where Rudis opens its widest lead in the entire
benchmark suite: **1,021,404 ops/sec vs. Dragonfly v2.1's 423,544 ops/sec (+141.2%)** and Valkey
9.2's 352,942 ops/sec (+189%).

That gap does not come from compiler flags. It comes from how Rudis structures `MGET` and `MSET`
across **two distinct execution paths** (`src/connection/squash.rs` and `src/router.rs:2387-2755`)
and what it deliberately refuses to allocate or schedule on the hot path.

### Path A: Pipelined `MGET` / `MSET` Folding (`src/connection/squash.rs`)

Consider what `MGET 10 random keys, pipeline 8` actually puts on the wire: a single TCP `read()`
delivers **8 `MGET` commands = 80 random keys** scattered across 16 shards.

In a shard-per-core engine that creates one multi-shard `Transaction` coordinator per command,
those 8 `MGET`s turn into **8 separate multi-shard transactions**. Each one allocates a
coordinator, acquires shard locks or schedules barriers, sends ~8 remote messages (`~64` messages
total), and parks waiting on 8 separate completion barriers.

Rudis takes the opposite approach. As we saw in the pipeline trace earlier, `try_squash_pipeline`
**dissolves all 8 `MGET`s into a single flat per-shard fan-out**. All 80 keys are bucketed by
target shard into the same `remote_batches[0..16]` array, local keys execute immediately on the
ingress core, and **at most 15 batched messages** leave the core for the *entire* 8-command
pipeline. All 8 `MGET`s pay **one single cross-core round-trip stall** instead of 8.

### Path B: Standalone Scatter-Gather (`begin_mget_resp` / `begin_mset`, `src/router.rs`)

What if the client is not pipelining — sending a standalone `MGET` or `MSET` (or calling
`write_mget_resp_atomic` / `mset_atomic`)? Rudis splits execution into a non-blocking **dispatch
phase** (`begin_mget_resp` / `begin_mset`) and a **completion phase** (`finish_mget_resp` /
`finish_mset`) engineered to eliminate every avoidable allocation, copy, and wakeup:

```text
Ingress Core 0: MGET k0..k9 (standalone)
  1. Single-shard fast path?  --> all keys local: 0 channels, write directly to `out`
  2. Bucket keys into pooled `mget_batch_pool` vectors (0 Vec allocs)
  3. Acquire pooled `MgetDescriptor { results: [UnsafeCell<Option<Bytes>>; N], remaining: AtomicUsize }`
  4. Fire `ShardMessage::ScatterMget` to touched remote shards (non-blocking)
  5. IMMEDIATELY execute `local_keys` on Core 0 *while remote shards run in parallel!*
  6. `wait_completed(cross_shard_spin(), &notify_rx)` (spin briefly before async park)
  7. Each remote shard wrote directly into its disjoint `descriptor.results[idx]` slot (0 merge copy!)
  8. Serialize `descriptor.results[0..N]` into `out`, recycle descriptor + batch Vecs to pools
```

Five small engineering details compound here into a large throughput difference:

1. **Zero-copy disjoint result slots (`UnsafeCell<Option<Bytes>>`):** When remote Shard 4 finishes
   looking up its 2 keys (say original command indices `2` and `7`), it does *not* allocate a reply
   `Vec` and push it back across a channel. Instead, it writes its `Option<Bytes>` directly into
   `descriptor.results[2]` and `descriptor.results[7]` (which no other shard is permitted to touch)
   and decrements `remaining` with `Release` ordering (`finish_shard()`). Once the ingress core
   observes `remaining == 0` with `Acquire` ordering, it reads `results[0..total_keys]` linearly
   with zero intermediate allocation or merge copy.
2. **Overlapping local and remote work:** Core 0 dispatches all `ScatterMget` / `ScatterMset`
   messages *before* probing its own `local_db`. By the time Core 0 finishes looking up its local
   keys, the remote shards have already started probing their segments in parallel.
3. **Adaptive spin-before-park (`cross_shard_spin()`):** A cross-core SPSC ring hop takes roughly
   **1–3 µs**. Immediately parking the async task on a channel or kernel futex would cost more in
   scheduler/wakeup latency than the remote hash lookup itself. `descriptor.wait_completed` spins
   briefly before falling back to `notify_rx.recv().await`, avoiding the wakeup cost on almost
   every call.
4. **Thread-local object pooling:** `mget_batch_pool`, `mget_keys_pool`, `mset_batch_pool`,
   `MgetDescriptor`, and notify channels are all recycled on the ingress core, eliminating
   per-command heap churn.
5. **Skipping the VLL transaction scheduler on the common path:** Dragonfly's multi-shard
   `MGET`/`MSET` runs through its general VLL `Transaction` machinery (creating a transaction
   coordinator, scheduling hops across shards, and updating per-shard `IntentLock` tables). Rudis
   bypasses all of that unless a reader actually collides 3 times with a concurrent cross-shard
   write.

**The honest trade-off:** In Rudis's lock-free `mset_atomic` path, two concurrent, uncoordinated
`MSET`s from different clients that write overlapping keys are not serialized against each other
(though `MGET` is still guaranteed never to see a torn `MSET`). That matches Redis's own contract
for unsynchronized concurrent writes; if an application needs strict writer-to-writer ordering
across multiple keys, `MULTI/EXEC` or `{hash_tag}` co-location provides it.

---

## Benchmarks: What 16 Cores Look Like (and Where We Still Lose)

We measure multicore throughput with `scripts/benchmark_multicore_suite.py` on a 32-physical-core Linux VM:
16 physical cores pinned to the server, 16 physical cores pinned to `memtier_benchmark`, SMT
(hyperthreading) siblings left idle to prevent noisy-neighbor jitter, 64 connections, 1 KB values,
3 interleaved 5-second rounds, reporting medians against **Dragonfly v2.1** and **Valkey 9.2.0**
(`--io-threads 16`):

| Workload (16 cores) | Rudis | Dragonfly v2.1 | Valkey 9.2.0 | Rudis vs. Dragonfly |
|---|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, no pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, no pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 random keys, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | **+141.2%** |
| `DEL` 10 random keys, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | **+111.1%** |

*(One note on intellectual honesty: an earlier version of our README compared against Dragonfly
v1.39, which had a slow path for pipelined `GET`s over ~64 bytes and made Rudis look ~5× faster
than it really was. Re-running against Dragonfly v2.1 gave the true +47.3% number above.)*

Equally important are the two regimes where Rudis does **not** win — because both reveal real
physical costs of a thread-per-core design:

1. **At 8 cores on unpipelined `SET` and 10-key `DEL`, Valkey 9.2 edges out Rudis.** When core
   count is modest and there is no pipeline to amortize cross-shard hops, Valkey's zero-hop single
   command thread is very hard to beat. Thread-per-core wins when you either have enough cores to
   saturate one thread or enough pipelining to amortize the mesh.
2. **At 8 cores on 64 KB–256 KB `SET`, Rudis sits at 0.82×–0.88× of Valkey.** The culprit is
   **cross-thread jemalloc deallocation**. When a 128 KB value arrives on Core 0 for a key owned by
   Core 5, Core 0's `query_buf` allocates the backing `Bytes` buffer from Core 0's jemalloc arena and
   hands ownership across the SPSC ring to Core 5. Later, when that key is overwritten or deleted,
   Core 5 frees a buffer that belongs to Core 0's arena — incurring a cross-thread jemalloc `free`
   on 7 out of 8 writes. Once payloads grow to **4 MB** (such as vLLM KV-cache blocks), raw memory
   bandwidth dominates allocator overhead and Rudis overtakes Valkey (**5.26 GB/s vs. 5.03 GB/s,
   1.05×**).

---

## One Subtle Connection-Loop Bug Worth Sharing

While hunting down a 30% flake in Redis's `unit/lazyfree` test (we will tell the `slowlog` half of
that debugging story in Part 2), we stumbled across a subtle memory-retention bug inside
`client_loop.rs` that illustrates how `BytesMut` behaves under the hood.

In Rust's `bytes` crate, a `BytesMut` is backed by a reference-counted heap buffer. When a client
sent a 1.04 MiB `SADD` command, the connection's `BytesMut` query buffer doubled to **2 MiB** to
hold the incoming frame. Parsing the command called `buf.split_to(1.04 MiB)`, which detached the
first 1.04 MiB slice for the command arguments — leaving the remaining **984 KiB** of spare
capacity still attached to the connection's `buf`.

At the end of every batch, our buffer-shrink helper was supposed to release oversized read buffers:

```rust
if buf.capacity() >= QUERY_BUF_KEEP_BYTES { /* drop and replace with fresh small buf */ }
```

Because `QUERY_BUF_KEEP_BYTES` was set to `1 MiB`, `984 KiB < 1 MiB` slipped right underneath the
threshold. Every connection that had *ever* received a 1 MiB command kept nearly a megabyte of
spare buffer pinned for the lifetime of the socket! Lowering `QUERY_BUF_KEEP_BYTES` to **512 KiB**
(`5db23c2`) and flushing jemalloc's thread cache when large buffers are released (`df147da`) closed
that leak completely.

---

## Takeaways

Thread-per-core on `io_uring` unlocks massive headroom on 16+ cores — especially for write-heavy
and pipelined workloads — and Rust's `!Send` + `Rc<RefCell<LocalDb>>` turns shared-nothing
isolation from a fragile convention into a guarantee enforced by the compiler. Yet spawning `N`
event loops is only the first 10% of the job. The real engineering work is eliminating the
per-command cross-core tax through **pipeline squashing**, keeping cross-shard `MSET`/`MGET`
lock-free in the common case with a **4-atomic seqlock**, and staying obsessive about where memory
is allocated and freed across cores.

In [Part 2](02-storage-engine-and-memory.md), we drop one layer deeper into the storage engine
itself: how Rudis packs keys, 40-bit TTLs, and SWAR-compressed values into 40-byte entries inside
16-way SIMD `RawSegment`s — and how we cut 1 KiB key memory to 15% below Valkey.

---

# Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte


In an in-memory database, **bytes per key is literally your cloud bill**. You can beat every
competitor by 2× on throughput, and production teams will still walk away if storing 100 million
keys costs 30% more RAM. Worse, memory problems rarely announce themselves in a 5-second
microbenchmark — they ambush you at 3 AM as a slow RSS climb, a sudden stop-the-world rehash spike,
or a "flaky" CI test that turns out to be a 3.5 MiB leak hiding in plain sight.

Memory layout is also a **speed** problem, not just a capacity problem. On modern hardware, reading
a byte from L1 cache takes roughly 1 nanosecond, whereas a cache miss to main RAM takes 50–100
nanoseconds. Every time a hash table chases a pointer across heap allocations, the CPU stalls
waiting for another 64-byte cache line from DRAM. Pack your metadata tightly and keep your lookup
path contiguous, and you win on *both* RAM footprint and throughput at the same time.

In [Part 1](01-thread-per-core-and-io-uring.md), we saw how each Rudis core owns a private
`Rc<RefCell<LocalDb>>` with zero locking on the hot path. In this second part, we open up
`src/table.rs` and `src/compact.rs` down to the bit level:
- Why classic chained hash tables hurt both CPU caches and RAM headroom, and how **extendible
  hashing** eliminates global rehashes.
- How Rudis's **`RudisFlatTable`** differs from Dragonfly's `DashTable`, and how a single `GET`
  probes 16 control bytes at once with SIMD.
- How `CompactKey` and `CompactStr` pack keys, 40-bit millisecond TTLs, and SWAR-compressed ASCII
  into a compile-time-enforced **40-byte `RudisEntry`**.
- Why Rudis uses **15.2% less RAM than Valkey 9.2 on 1 KiB values** (a story about jemalloc size
  classes) and trails by ~5 bytes at 32 B.
- Two real production-testing war stories: a 30% CI flake that exposed a 3.5 MiB/entry slowlog
  leak, and a Rust `Vec` doubling trap that burned over 150 MiB during bulk loads.

---

## Why Rudis Chose `RudisFlatTable`: Valkey `dict` vs. Dragonfly `DashTable` vs. Rudis

When designing the per-shard hash table, we had three real options: port Redis / Valkey's classic
chained `dict`, clone Dragonfly's displacement-based `DashTable`, or build a hybrid tailored to
Rust's ownership model and fork-less snapshots. Putting all three side by side makes it clear why
we built **`RudisFlatTable`** (`src/table.rs:2604`):

| Design Axis | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **Growth / Resize** | Global power-of-two doubling (`ht[0]` → `ht[1]` incremental rehash) | Extendible hashing: split one fixed segment (~48 KiB) | Extendible hashing: split one 1,024-slot `RawSegment` (~48 KiB) + buddy merge |
| **Collision / Probing** | Heap-allocated linked-list chains (`dictEntry*` pointer chasing) | 2-choice 14-slot buckets + cuckoo-like **displacement** + 4 stash buckets | **16-byte SwissTable SIMD** linear group probing + 4 stash slots (no displacement) |
| **Entry Storage** | Separate heap `dictEntry` + `robj` + `sds` allocations | Stored **inline** inside bucket slots | **Decoupled**: 3 B probe metadata (`ctrl` + `slot_idx`) + dense `entries` arena |
| **Empty-Slot Cost** | 8 B bucket pointer + allocator fragmentation | Full bucket slot width (~16–24 B) | **Only 3 bytes** (`1 B ctrl + 2 B slot_idx`) |
| **Snapshot Walk** | Pointer chasing + OS `fork()` | Sparse bucket scan across segments | **Contiguous `Vec<RudisEntry>` scan** (skips zero empty hash slots!) |

### Why Not Valkey's `dict`?

Classic Redis and Valkey store every database in a power-of-two **chained hash table**: an array of
bucket pointers where each colliding bucket is a singly linked list of heap-allocated `dictEntry`
nodes. That design is simple and battle-tested, but it pays two steep taxes on modern hardware:

1. **Pointer chasing kills L1/L2 cache:** A single `GET` dereferences the bucket array → `dictEntry`
   → `sds` key string → `robj` value wrapper → `sds` value payload. Each hop can land on a
   different cache line, turning one lookup into a chain of dependent RAM stalls.
2. **Global table doubling spikes memory:** When a 50-million-key table fills up, Redis allocates a
   second bucket array twice the size (`ht[1]`) and incrementally rehashes from `ht[0]` to `ht[1]`
   across millions of subsequent commands. Both tables remain alive in RAM throughout the resize.

### First Principles: What Is Extendible Hashing?

Both Dragonfly and Rudis avoid global rehashes by using **extendible hashing**. Instead of one
giant flat bucket array, the hash table is split into two levels:

- A small top-level **`directory`** array of length $2^{\text{global\_depth}}$, indexed by the
  **top `global_depth` bits** of the 64-bit key hash.
- A collection of fixed-ceiling leaf tables — in Rudis, **`RawSegment`**s (~48 KiB each, fitting
  comfortably inside L1/L2 cache).

Multiple adjacent directory slots can point to the *same* `RawSegment` until that segment fills up.
When a segment reaches its load limit, Rudis allocates **one** new sibling `RawSegment`, increments
both segments' `local_depth` by 1, redistributes only those ~896 keys using their next hash bit,
and rewires the directory pointers:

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

If a segment splits when `local_depth == global_depth`, the `directory` pointer array doubles (a
tiny array of `Rc` pointers, not the keys themselves). The other 10,000 segments in the shard are
never touched. Every split finishes in a few microseconds with zero global pause.

### How `RudisFlatTable` Differs from Dragonfly's `DashTable` — and Why

While Dragonfly and Rudis share extendible hashing at the top level, they diverge sharply **inside
each segment**.

Dragonfly's `DashTable` stores keys and values *directly inside* fixed-size 14-slot buckets and
uses 2-choice probing plus **displacement** (similar to cuckoo hashing: when a bucket is full, it
evicts an existing key to its alternate bucket to make room). That pushes bucket load factors up to
~85–90%, giving Dragonfly very tight memory on tiny values — at the cost of more complex
displacement mutations and sparser bucket scanning during snapshots.

Rudis instead **decouples probing from storage** inside every `RawSegment` (`SEG_CAP = 1024`,
`STASH_CAP = 4`). That single architectural choice gives us four compounding benefits:

1. **Zero displacement complexity and predictable insert latency:** Probing uses 16-byte
   **SwissTable SIMD** linear group scanning (`ctrl: [u8; 1024 + 16]`) with 4 overflow stash slots.
   An insert never evicts or shuffles existing keys between buckets, which keeps worst-case insert
   latency rock-solid and makes userspace copy-on-write snapshot cursors dramatically simpler.
2. **Empty hash slots cost only 3 bytes instead of 42 bytes:** In an inline open-addressed table,
   leaving 30% of hash slots empty wastes 30% of full 42-byte key-value slots. Because Rudis stores
   the 40-byte `RudisEntry` and 2-byte `last_access` in a **dense `entries` arena** (recycling
   freed slots in O(1) via a `holes: Vec<u64>` bitset), we can run the hash layer at a comfortable
   **65–70% load factor** — where linear SIMD probing averages **~1.05 groups per lookup** (almost
   always a single 16-byte L1 cache read!) — while the 40-byte `entries` arena stays **~95% dense**
   without needing displacement.
3. **Cache-hot SIMD probing:** Checking 16 candidate slots reads 16 contiguous `u8` fingerprint
   bytes in one cache line and never touches a single 40-byte `RudisEntry` until a 7-bit H2 tag
   actually matches.
4. **Contiguous iteration for fork-less snapshots (`BGSAVE` / `FULLRESYNC` / `ASM`):** Walking live
   keys for a snapshot or `SCAN` iterates the dense `entries` vector linearly rather than chasing
   linked-list pointers (Valkey) or stepping over empty bucket slots. And after mass deletes, when
   two buddy segments drop to `<= MERGE_MAX_ITEMS` (`256` combined entries — far below the 7/8
   split point so they never ping-pong), `shrink_step` automatically merges them back into one
   segment.

**The honest trade-off vs. Dragonfly:** Dragonfly's inline DashTable + LZF compression still edges
out Rudis on tiny 32 B keys (**87 B/key vs. Rudis's 94.1 B/key** on incompressible random bytes,
and more on highly compressible repeated text), whereas Rudis's decoupled arena gives faster
pipelined `GET`/`MGET` (+47% / +141% on 16 cores) and simpler fork-less snapshot iteration.

---

## Tracing a Single `GET` Through a `RawSegment`

If you open `src/table.rs` for the first time, **`RawSegment`** is the single most important struct
to understand. Each `RawSegment` is a self-contained mini hash table holding up to ~896 live keys
(backed by `1,024` SwissTable probe slots plus 4 stash slots), organized as five parallel compact
arrays separating hot probing metadata from the key-value payload:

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

*(Note the `+ 16` padding on `ctrl`: duplicating the first 16 control bytes at the tail lets a
16-byte SIMD load at any starting offset read 16 contiguous bytes without wrap-around branches.)*

Now watch what happens when `GET "user:42"` arrives on the owning core with its precomputed 64-bit
hash `h` (carried across the SPSC mesh from Part 1, so we never hash `"user:42"` twice):

```text
64-bit key hash `h`:
┌──────────────────────┬─────────────────────────────┬─────────────┐
│ top global_depth bits│         middle bits         │ bottom 7 b  │
└──────────┬───────────┴──────────────┬──────────────┴──────┬──────┘
           │                          │                     │
           ▼                          ▼                     ▼
   directory[idx]             16-slot group in ctrl    H2 tag (1 byte)
   -> RawSegment              (SIMD 16-byte load)      compared vs 16 slots
```

1. **Directory lookup (1 array load):** The top `global_depth` bits of `h` index `self.directory`,
   giving the owning `RawSegment`.
2. **16-way SIMD fingerprint probe (`probe_group_match_del_empty`, `src/table.rs:1796`):** The
   bottom 7 bits of `h` form a 1-byte H2 fingerprint `tag`, while the middle bits pick a starting
   16-slot group inside `ctrl`. Each byte in `ctrl` is either `EMPTY`, `DEL` (tombstone), or a
   7-bit H2 tag of an occupied slot. In a single SIMD operation, Rudis compares `tag` against all 16
   bytes of `ctrl[group..group+16]` simultaneously, producing a 16-bit `match_mask` and
   `empty_mask`. Only slots whose bit is set in `match_mask` are inspected — roughly 127 out of 128
   non-matching keys are rejected without ever touching `entries`! If `empty_mask != 0`, the probe
   chain ends immediately: the key cannot exist.
3. **Indirection to the dense arena:** For each candidate bit set in `match_mask`, Rudis reads the
   2-byte arena index `i = self.slot_idx[slot] as usize` and compares `self.entries[i].key` against
   `"user:42"`. Because `entries` is packed densely (with freed positions recycled in O(1) via the
   `holes` bitset), empty hash slots waste only **3 bytes** (`ctrl` + `slot_idx`) instead of 42
   bytes.
4. **Access clock stamp:** On a hit, Rudis updates `self.last_access[i]` in place (2 bytes) and
   returns the value — often without dereferencing a single heap pointer if both key and value are
   stored inline.

---

## Bit-Level Packing: Fitting Every Entry into 40 Bytes

Once a lookup lands on `entries[i]`, every byte inside `RudisEntry` matters — at 10 million keys,
even 8 bytes of accidental struct padding costs 80 MB of RAM. Rudis guards its core structs with
compile-time size assertions (`src/table.rs:1426, 1661`, `src/compact.rs:84, 496`). If a future
refactor accidentally adds even one padding byte, the crate refuses to compile:

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche optimization
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

Notice that second line: `Option<CompactKey>` is still **24 bytes**, not 32 bytes. That is Rust's
**niche optimization** at work: because `CompactKey`'s internal enum discriminant does not use all
256 possible byte values, the Rust compiler encodes `Option::None` using one of the unused tag
values for free.

### `CompactKey` (24 bytes): Inline Keys *and* Inline 40-Bit TTLs

In Redis and Valkey, setting a TTL (`EX` / `PX`) on a key inserts a second entry into a completely
separate `expires` hash table — paying another bucket pointer, another key pointer, and an 8-byte
timestamp, plus a second hash lookup whenever the key is read or deleted.

Rudis eliminates the `expires` table entirely by embedding the expiration deadline directly inside
the 24-byte `CompactKey`:

- **Keys ≤23 bytes without a TTL** live inline in `Inline23([u8; 23])` plus a 1-byte enum tag:
  **zero heap allocations, zero TTL overhead**.
- **Keys ≤18 bytes *with* a TTL** use `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`. The 5-byte
  tail stores a **40-bit millisecond deadline** (`pack_ttl_ms`, covering ~34.8 years at Redis's
  exact 1 ms expiry precision). A realistic session key like `"session:9f82a1"` with `EX 3600`
  still takes **zero heap allocations** and zero extra hash-table entries.
- **Longer keys** fall back to `Heap(Box<[u8]>)` or `HeapTtl(Box<[u8]>)`. In `HeapTtl`, the 8-byte
  nanosecond deadline is prefixed onto the front of the *same* heap allocation as the key bytes, so
  a single cache miss fetches both the key and its expiry together.

### `CompactStr` (16 bytes): Inline + SWAR 5/6/7-Bit Packing + Lazy `Bytes`

The 16-byte `RudisValue` wraps `CompactStr` (alongside tagged handles for hashes, lists, sets,
sorted sets, streams, and NVMe `TieredPointer`s). To squeeze maximum density out of string values
without hurting CPU speed, `CompactStr` uses four length tiers — including **SWAR (SIMD Within A
Register)** bit packing, a technique that packs or unpacks 8 bytes at once inside a single 64-bit
integer register using branchless bit shifts and masks:

1. **Raw inline (≤15 bytes):** `Inline15([u8; 15])` stores arbitrary binary bytes directly inside
   the 16-byte value with zero heap allocation.
2. **Inline 6-bit and 5-bit ASCII packing (16–24 bytes):** Real-world short strings (UUID
   fragments, JSON tokens, decimal numbers, short identifiers) rarely use all 256 byte values.
   `CompactStr` packs restricted ASCII alphabets at 5 or 6 bits per character (`Packed6A/B`,
   `Packed5A/B`), fitting up to **24 bytes** directly inside the 16-byte stack handle with zero
   heap allocation.
3. **SWAR 7-bit heap packing (`HeapPacked`):** Standard ASCII bytes always have their top bit set
   to `0` — meaning 1 out of every 8 bits is wasted. For longer ASCII strings (`25..SHARE_MIN`),
   `pack7_u64` squeezes 8 ASCII bytes into 7 bytes using three branchless shifts and masks.
   Crucially, `heap_pack_pays` checks `alloc_class(packed_len(n)) < alloc_class(n)` *before*
   packing. Why? Memory allocators like **jemalloc** round every allocation up to fixed **size
   classes** (bins such as 32 B, 48 B, 64 B, etc.). Packing a 40-byte string down to 35 bytes saves
   zero RAM because *both* 40 B and 35 B land in jemalloc's 48-byte bin — so Rudis skips packing
   and avoids the unpack CPU cost. Packing a 36-byte string down to 32 bytes, however, drops the
   allocation from the 48 B bin to the 32 B bin, saving a real 16 bytes per key!
4. **Lazy `Shared(Box<Bytes>)`:** Values `>= SHARE_MIN` are reference-counted so `GET` and
   replication never copy megabyte payloads.

### One 2-Byte Clock for Both LRU and LFU (`src/table.rs:1821-1860`)

When memory reaches `maxmemory`, Redis-compatible servers evict keys using either **LRU** (Least
Recently Used, tracking *when* a key was last touched) or **LFU** (Least Frequently Used, tracking
*how often* a key is accessed with logarithmic decay). Valkey pays 24 bits (3 bytes) per object for
its eviction clock.

Rudis pays only **2 bytes** (`u16`) per live entry in `last_access`, and reuses those exact same
16 bits for both policies:
- Under **LRU** policies, `last_access[i]` stores a coarse 16-bit second counter
  (`lru_now().wrapping_sub(last)`, exact up to ~18.2 hours).
- When a `*-lfu` policy is active (`LFU_ACTIVE = true`), those same 2 bytes switch to Redis's split
  layout: the high byte stores the last decrement minute (`mod 256`), and the low byte holds the
  logarithmic access counter (initialized to `LFU_INIT_VAL = 5` and decayed identically to Redis's
  `LFUDecrAndReturn`).

Switching eviction policies adds **zero bytes** per key.

---

## Memory Benchmarks: Why Rudis Beats Valkey by 15% at 1 KiB (and Trails by 5 B at 32 B)

Memory benchmarks are notoriously easy to game. For example, Redis's `DEBUG POPULATE` fills every
value with a single repeated byte, which lets Dragonfly's LZF compression shrink 1 KiB values down
to a few bytes and completely distort the table.

We measure memory honestly with `scripts/benchmark_memory.py` on 8 threads using **random,
incompressible binary bytes**:

| Dataset | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **10,000,000 keys × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **1,000,000 keys × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

Those two rows tell a revealing story about allocator size classes.

### Why Rudis Beats Valkey by 204 Bytes per Key (−15.2%) at 1 KiB

At **1 KiB**, Rudis uses **1,142 B/key** compared to Valkey 9.2's **1,346 B/key** — saving **204
bytes on every single key (−15.2%)** and landing within 2.3% of Dragonfly.

The explanation is pure jemalloc bin arithmetic:

```text
Valkey 9.2 (1,024 B value):
  [sds header (5–9 B)] + [1,024 B payload] + ['\0' (1 B)] = ~1,034 B
  └── Crosses jemalloc's 1,024 B boundary!
      jemalloc rounds up to 1,280 B bin ──► 246 B wasted per key! (+ robj)

Rudis (1,024 B value):
  Box<[u8]> = exact 1,024 B (no prefix header, no null terminator)
  └── Lands cleanly inside jemalloc's 1,024 B bin ──► 0 B bin waste!
```

Because Valkey wraps every string in an `sds` header (5–9 bytes) plus a trailing C null terminator
(plus a separate `robj` struct), a 1,024-byte value balloons to `~1,034 B` — pushing it just over
jemalloc's 1,024-byte threshold into the **1,280-byte size class** and wasting 246 bytes on every
key. Rudis stores the payload as an exact `Box<[u8]>` with no prefix header and no null byte, so it
fits flush inside jemalloc's 1,024-byte bin.

### The Exact Byte Budget at 32 B

At **32 B random binary values**, Rudis's `94.1 B/key` RSS (`85.3 B/key` `used_memory`) breaks down
transparently:
- `40 B` — `RudisEntry` (`24 B` `CompactKey` + `16 B` `RudisValue`)
- `2 B` — `last_access` LRU/LFU clock
- `~4.5 B` — `ctrl` + `slot_idx` amortized at ~65–70% hash load
- `~2.5 B` — `entries` arena slack
- `32 B` — heap `Box<[u8]>` landing cleanly in jemalloc's 32 B bin
- `~13 B` — directory, segment headers, and jemalloc page metadata

That is ~5 bytes more per key than Valkey, while populating all 10 million keys in **3.7–4.9
seconds vs. Valkey's 14.3 seconds**.

---

## Two War Stories from Production Testing

No memory architecture survives first contact with real workloads unscathed. Two of our most
instructive fixes came from refusing to shrug off "slightly weird" memory numbers.

### Story 1: The 30% `unit/lazyfree` CI Flake That Was Really a 3.5 MiB/Entry Leak

Redis's official `unit/lazyfree` TCL test verifies that asynchronous deletion (`UNLINK`) genuinely
returns memory to the operating system. The test builds a 100,000-element set using a single
massive `SADD` command, calls `UNLINK` on the key, and asserts that the server's process RSS drops
substantially.

For weeks, `unit/lazyfree` failed roughly 30% of the time in CI. It would have been easy to blame
jemalloc background decay timing and bump the test's sleep interval. Instead, we dumped allocator
statistics right after `UNLINK` — and saw something bizarre. The 100,000-element set *had* been
completely freed, yet **3.5 MiB remained permanently pinned inside the server**.

Tracing the allocation site led straight to `src/slowlog.rs`. Because the 100,000-argument `SADD`
took long enough to exceed the slowlog threshold, our slowlog recorder logged it. Inside the
recorder, we cloned all 100,000 arguments into a `Vec<Bytes>` and then trimmed it to Redis's
31-argument display cap with `argv.truncate(31)` — **without calling `shrink_to_fit()`**. In Rust,
`Vec::truncate` drops the tail elements and lowers `len`, but leaves `capacity` untouched. Every
slow command with a huge argument list trapped a 3.5 MiB empty backing array inside the slowlog ring
buffer until 128 newer slow commands evicted it!

The fix took three targeted changes:
1. Truncate `argv` *before* cloning (`2819ba4`) so the slowlog never allocates more than 31 slots.
2. Explicitly flush jemalloc's thread-local cache (`thread.tcache.flush`) after lazyfree `UNLINK`
   and `FLUSH` (`df147da`) so freed pages don't linger in thread caches.
3. Tune jemalloc's page decay (`dirty_decay_ms=1000, muzzy_decay_ms=0`, `d6eb604`) so unused pages
   return promptly to the OS.

`unit/lazyfree` went from 30% flaky to **100% green**, and the jemalloc decay tuning cut
10M-key steady-state RSS by ~10% as a bonus.

### Story 2: Eliminating 150+ MiB of `Vec` Doubling Spikes After `RawSegment` Splits (`5326374`)

Because `RudisFlatTable` distributes 10 million keys across roughly **15,000 independent
`RawSegment`s**, any per-segment over-allocation gets multiplied 15,000×. During bulk-load
profiling, we noticed peak RSS surging far above steady-state `used_memory`, even though our
per-entry byte math looked airtight.

Auditing `RawSegment::insert_at` exposed an expensive interaction with Rust's default `Vec` growth
strategy. When a `RawSegment` reached ~896 live keys and split into two ~448-key children, each
child allocated its arena tightly with `reserve_entries_exact(448)`. That sounded thrifty — until
the **very next** insert arrived at that child. On `self.entries.push(entry)`, `Vec` saw
`len == capacity == 448` and immediately applied its standard **2× doubling policy**, jumping
straight from `448 → 896`!

In a single push, every freshly split segment allocated **448 empty 40-byte slots (~18 KiB wasted
per segment)**. Multiplied across thousands of segments during a 10M-key load, that single doubling
step burned **over 150 MiB** of unused RAM.

We replaced `Vec`'s 2× doubling with bounded **64-entry `reserve_exact` step growth** (~2.5 KiB per
step, capped at `SEG_CAP + STASH_CAP`) for both `entries` and `last_access`, and tightened
`trim_step`'s idle compaction threshold from 12.5% to 6.25%. Bulk-load doubling spikes vanished
completely, settled 10M × 32 B RSS dropped to **94.1 B/key** (`used_memory` **85.3 B/key**), and
the 10M-key fill time stayed at **4.9 s** with zero throughput regression.

---

## Takeaways

Winning on memory is a game of respecting CPU cache lines, allocator size classes, and refusing to
trust "flaky" memory tests. Extendible hashing eliminates stop-the-world rehashes, decoupling
3-byte SIMD probe metadata from a dense 40-byte `entries` arena gives fast lookups without
displacement complexity, embedding 40-bit TTLs in `CompactKey` eliminates the `expires` dictionary,
and exact `Box<[u8]>` sizing beats Valkey by 15.2% on 1 KiB payloads.

In [Part 3](03-forkless-persistence-and-3x-full-sync.md), we move from RAM to the wire and disk:
how Rudis produces point-in-time RDB snapshots with zero `fork()` calls, how we sped up full sync
by **3.14×** (to 594 MB/s), and why a naive in-memory `Vec<u8>` diskless buffer lost to disk by
35% until we replaced it with Linux `memfd_create`.

---

# Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`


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

---

# Part 4: Built-in Sentinel HA, Redis Cluster, and Atomic Slot Migration


If you want a single master with two replicas in production on Redis or Valkey, you immediately
run into an operational tax that every SRE knows by heart. You either deploy **three separate
Redis Sentinel daemons** alongside your three data nodes — doubling your process count, adding a
second configuration language, a second monitoring surface, and a second set of TLS certificates to
rotate — or you deploy a **6-node Redis Cluster** (3 masters + 3 replicas), because Redis Cluster
only lets slot-holding masters vote in failover elections.

Rudis supports full sharded Redis Cluster (including Redis 8.4's Atomic Slot Migration), **and** it
eliminates the Sentinel daemon tax for 1-master + 2-replica deployments. In this fourth part of the
series, we first build up Redis Cluster's core primitives from scratch — 16,384 hash slots, the
gossip protocol, failover voting, and `MOVED`/`ASK` redirections — so the rest of the architecture
clicks effortlessly. Then we trace a `SIGKILL` master failover millisecond by millisecond inside
`src/cluster.rs`, walk through how minority-partition `CLUSTERDOWN` fencing prevents split-brain
writes, examine why naive slot migration drops writes or stalls clients and how stepped
copy-on-write snapshots cut Atomic Slot Migration `PING` stalls from **2.4 s to <0.5 s**, and share
three real production bugs caught by `redis-py 8` and live `kind` Kubernetes testing.

---

## Redis Cluster From First Principles

Before diving into Rudis's internals, it helps to have a crisp mental model of the four moving
parts that make Redis Cluster work without any external coordinator like ZooKeeper or etcd.

### 1. 16,384 Hash Slots and Hash Tags
Instead of hashing keys directly to node IP addresses (which breaks whenever you add or remove a
node), Redis Cluster introduces an indirection layer of exactly **16,384 logical hash slots**
(`0..16383`). Every key maps deterministically to one slot via:

```text
slot = CRC16(key) mod 16384
```

If a key contains curly braces — for example `user:{42}:profile` and `user:{42}:cart` — only the
substring inside the first `{...}` (`42`) is hashed. These **hash tags** guarantee that related
keys land in the exact same slot so multi-key commands (`MGET`, `MSET`, `MULTI/EXEC`, Lua scripts)
can execute atomically on a single node. Each master owns a subset of the 16,384 slots; together,
the masters cover all 16,384 slots.

### 2. The Gossip Protocol (`PING` / `PONG`, `PFAIL` → `FAIL`)
Every node opens a second TCP port called the **cluster bus** (`client_port + 10000`) and
periodically exchanges binary `PING`/`PONG` heartbeats with peers. Each heartbeat carries a small
gossip section summarizing what that node believes about a few other nodes' health, roles, and
epochs.

Failure detection uses a two-stage quorum so a single flaky network link cannot trigger a false
failover:
- **`PFAIL` (Probable Fail — subjective):** If node A has not received a `PONG` from node B for
  longer than `cluster-node-timeout`, node A marks B as `PFAIL` locally and gossips that opinion.
- **`FAIL` (Confirmed Fail — objective):** Once a **majority of voting nodes** agree that B is
  `PFAIL`, B is promoted to `FAIL` and a `FAIL` packet is broadcast cluster-wide, authorizing B's
  replicas to run a failover election.

### 3. Epochs and Failover Voting
Cluster topology changes are ordered by monotonically increasing logical clocks called **epochs**:
`currentEpoch` (the highest epoch a node has seen anywhere in the cluster) and `configEpoch` (the
epoch at which a master claimed its current slots). When a master enters `FAIL`, its replicas
increment `currentEpoch` and broadcast `FAILOVER_AUTH_REQUEST`. Voters cast at most one vote per
epoch, preferring the replica with the highest replication offset. The winner bumps its
`configEpoch`, claims the dead master's slots, and broadcasts its new ownership.

### 4. Client Redirections: `MOVED` vs. `ASK`
Cluster-aware clients cache a local copy of the 16,384-slot map so they can route requests directly
to the right master in a single hop. When topology changes, servers steer clients with two distinct
redirect errors:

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

Notice the difference: **`MOVED`** means "my slot table is authoritative and this slot belongs to
Node B permanently — update your cache." **`ASK`** means "this slot is *mid-migration* right now;
ask Node B for *this one command* (prefixed with `ASKING`), but keep routing future commands to
Node A until the migration finishes."

---

## Zero-Sentinel 1M+2R High Availability (`src/cluster.rs`)

Now you can immediately see why standard Redis Cluster forces you to deploy at least **6 nodes**
(3 masters + 3 replicas): in standard Redis Cluster, **only slot-holding masters can vote**. If you
have 1 master and 2 replicas, there is only 1 voter (`1` master), and when that master dies,
0 voters remain — so the two surviving replicas can never reach quorum to elect a new master! That
is why teams running a single shard had to bolt on 3 separate Redis Sentinel processes.

Rudis eliminates the Sentinel daemon tax cleanly. Start three Rudis nodes with
`--cluster-enabled yes --cluster-replica-votes yes`, assign slots `0..16383` to node 0, and point
nodes 1 and 2 at node 0 with `CLUSTER REPLICATE` (or run `scripts/setup_ha.sh`). No Sentinel
process is running anywhere — yet the three nodes form a self-healing, Sentinel-API-compatible HA
group.

The entire mechanism hinges on one tiny predicate (`ClusterHub::replicas_vote`,
`src/cluster.rs:4385`):

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

When `cluster-replica-votes` is enabled **and fewer than 3 masters serve slots** (such as 1M+2R),
every node in the group — master and replicas alike — becomes a voter, giving a majority quorum of
`3 / 2 + 1 = 2`. Better yet, the moment your workload grows and you scale out to a standard 3+
master sharded cluster, `masters_serving` reaches 3, `replicas_vote` automatically switches off,
and Rudis follows standard Redis Cluster master-only voting with zero configuration changes!

### Millisecond-by-Millisecond: What Happens When `n0` Takes a `SIGKILL`

Let's follow an actual failover from our chaos test (`scripts/soak_ha.py`, with
`cluster-node-timeout 2000` and continuous `WAIT 1` committed writes):

```text
  t=0.00s        t≈2.00s            t≈2.50–3.20s          t≈3.29s              t≈3.38s
  ───────        ───────            ────────────          ───────              ───────
  n0 SIGKILL     n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 publishes
  TCP repl cut   pfail+me >= 2 ──►  offset-ranked vote    claims 0..16383      +switch-master
  PONG stops     FAIL <n0_id>       n1 wins (votes >= 2)  /readyz/master=200   Sentinel SDKs cut over
```

1. **`t = 0.00 s` — Master killed.** `n0` dies instantly with `SIGKILL`. Both `n1` and `n2` lose
   their replication TCP link to `n0` and begin retrying `CONNECT`, while their cluster bus gossip
   loops stop receiving `PONG`s from `n0`.
2. **`t ≈ 2.00 s` — `PFAIL` → `FAIL` quorum (`note_unreachable`, `src/cluster.rs:4705`).** Once
   `now - node.pong_recv > cluster_node_timeout`, both `n1` and `n2` mark `n0` as `PFAIL` and
   gossip that status to each other. As soon as `pfail_reports + me >= 2` (both surviving voters
   agree), `n0` transitions to `FAIL` and `FAIL <n0_id>` is broadcast.
3. **`t ≈ 2.50–3.20 s` — Offset-ranked election.** Each surviving replica increments
   `current_epoch` and broadcasts `FAILOVER_AUTH_REQUEST` carrying its replication offset. Voters
   grant at most one vote per epoch, and only to a candidate whose replication offset is at least
   as high as their own. With `n1` and `n2` voting, the most up-to-date replica wins `votes >= 2`.
4. **`t ≈ 3.29 s` — Atomic promotion & broadcast.** The winning replica (`n1`) terminates its dead
   replication worker, calls `repl.make_master()`, updates its role to `"master"`, inherits slots
   `0..16383`, queues a Sentinel `+switch-master` event, and broadcasts
   `FAILOVER_ANNOUNCE <n1_id> <epoch> 0-16383`. Simultaneously, `/readyz/master` on `n1` flips from
   HTTP `503` to `200`, and `SENTINEL GET-MASTER-ADDR-BY-NAME mymaster` returns `n1` on every
   surviving node.
5. **`t ≈ 3.38 s` — `+switch-master` Pub/Sub delivery.** A 100 ms background loop on Shard 0
   (`src/server.rs:2937`) drains `hub.take_switch_master_events()` and publishes
   `mymaster <old_ip> <old_port> <new_ip> <new_port>` on channel `+switch-master`. Sentinel SDKs
   subscribed to that channel switch immediately without waiting for their polling timer.
6. **Old master returns (`rejoin = 0.16–0.53 s`).** When `n0` restarts (or reconnects after a
   network partition), it sees `n1`'s higher `config_epoch` owning `0..16383`, automatically
   demotes itself via `take_follow()`, starts replicating from `n1`, and flips `/readyz/replica` to
   `200`.

### What About Split-Brain? Minority Partition Fencing (`update_cluster_state`)

A `SIGKILL` is actually the easy failure mode; a **network partition** that isolates `n0` while
keeping its process alive is how databases silently lose committed writes. If `n0` kept accepting
writes on the minority side of a network split while `n1` got elected on the majority side, the two
sides would diverge, and `n0`'s writes would vanish when it later rejoined as a replica.

Rudis enforces Redis's minority rule (`src/cluster.rs:4746`): whenever a slot-serving master sees
`reachable_voters < total_voters / 2 + 1` (for 1M+2R, `1 < 2`), it immediately sets
`cluster_down = true`. From that moment on, `n0` rejects all data writes with `-CLUSTERDOWN` and
flips `/readyz/master` to `503` so Kubernetes services and load balancers immediately stop routing
traffic to it. Even when the partition heals, `n0` stays fenced for
`rejoin_delay = node_timeout.clamp(500, 5000)` ms so it has time to hear `n1`'s higher epoch over
gossip and demote itself cleanly before accepting any command.

Here is an actual 3-round chaos run from `scripts/soak_ha.py`:

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## Why Naive Slot Migration Hurts — And Stepped CoW Atomic Slot Migration (ASM)

Moving hash slots from one shard to another while serving live traffic is one of the trickiest
operations in any distributed database.

In classic Redis Cluster, resharding worked **one key at a time** via `CLUSTER SETSLOT MIGRATING` /
`IMPORTING` + `MIGRATE`. That legacy approach has three well-known pain points:
1. **Per-key round trips and blocking:** Each `MIGRATE` serializes a key, sends it synchronously
   over TCP, waits for the destination's `OK`, and deletes it locally — blocking the event loop on
   large keys and taking minutes for millions of keys.
2. **Broken multi-key commands:** While half of a slot's keys live on Node A and the other half
   live on Node B, any multi-key command (`MGET`, `MULTI/EXEC`, Lua) touching keys on both sides
   fails with `-TRYAGAIN` until the migration finishes.
3. **`ASK` redirect storms:** Clients bounce back and forth with `-ASK` errors for every key that
   has already moved.

To fix this, **Redis 8.4 introduced Atomic Slot Migration (ASM)** (`CLUSTER MIGRATION
IMPORT/CANCEL/STATUS`). Instead of moving keys one by one, ASM moves entire slot ranges as a single
atomic unit: the source node sends a point-in-time snapshot of the migrating slots, streams
incremental writes while the destination imports, briefly pauses writes at the very end for
handoff, and flips slot ownership cleanly — so clients never see a half-migrated slot.

### Making ASM Non-Blocking Without `fork()`

Because Rudis doesn't `fork()`, our very first ASM implementation serialized every key in the
migrating slot range in one synchronous pass. It was 100% atomic, and on small tests it looked
great. Then we ran a realistic benchmark: **100,000 × 1 KB keys**. That synchronous pass stalled
`PING` on the source shard for **2.4 seconds** (~5 seconds per GB of migrated keys) — completely
unacceptable for live production resharding.

The fix was to rewrite ASM to reuse the exact same **stepped userspace copy-on-write snapshot
engine** (`AofImage`) from Part 3:

```text
  Source Node (N Shards)                                  Destination Node
  ──────────────────────                                  ────────────────
  1. Stepped CoW Snapshot (~1 ms slices per shard,
     interleaved with normal client commands) ─────────►  Bulk RESTORE stream
     [64 MiB backpressure cap prevents source OOM]
  2. Live write to not-yet-dumped key:
     dump pre-image first + append write to delta buf ──► Ordered delta stream
  3. Brief write pause at tail ─────────────────────────► Atomic slot handoff
                                                          (0 torn multi-key ops!)
```

- **~1 ms cooperative steps:** Each shard walks its migrating slots in ~1 ms slices interleaved
  with normal client commands, so regular `GET`/`SET`/`PING` traffic keeps flowing smoothly.
- **64 MiB backpressure cap:** The snapshot pipeline never buffers more than **64 MiB** ahead of
  what the destination has actually consumed, so a slow or network-constrained destination can
  never OOM the source node.
- **Exact-once live writes:** Any client write to a not-yet-dumped key dumps its pre-image into the
  snapshot stream first, while the new write streams in order into the destination's sync buffer.
  At the very end, once the delta buffer is nearly empty, Rudis briefly pauses writes for the
  migrating slots, drains the last few bytes, and flips ownership atomically across all shards.

On the exact same 100k × 1 KB migration benchmark, the source's slowest `PING` dropped from **2.4
seconds to under 0.5 seconds** (even in a debug build!), while concurrent `INCR`s landed exactly
once with zero loss or duplication.

---

## Three Production Bugs Caught by Real SDKs & `kind`

Testing high availability with unit tests alone is never enough — unit tests only validate the
assumptions *you* wrote into them. Three real production bugs only surfaced when we pointed
external client SDKs, power-loss durability audits, and live Kubernetes clusters at Rudis:

### Bug 1: `redis-py 8.1` RESP3 Sentinel Crash (`a0dc8f8`)

Rudis implements Redis Sentinel's discovery commands (`SENTINEL MASTERS`, `SENTINEL REPLICAS`,
`SENTINEL GET-MASTER-ADDR-BY-NAME`) natively inside the server so existing Sentinel clients work
out of the box with zero separate Sentinel daemons.

On the very first run of our 7-SDK compatibility matrix's Sentinel scenario, however, `redis-py
8.1` crashed immediately with `AttributeError: 'list' object has no attribute 'items'`. Why?
Unlike older RESP2 clients, `redis-py 8` negotiates **RESP3** (`HELLO 3`) by default and expects
each Sentinel metadata record to arrive as a RESP3 `%N` map — whereas Rudis's handler always
emitted RESP2 `*2N` flat arrays regardless of the connection's negotiated protocol version.

Checking `CURRENT_CLIENT_RESP3` inside `write_kv_map` — emitting RESP3 `%N` maps on RESP3
connections and `*2N` arrays on RESP2 connections — was a 6-line fix. Immediately afterward,
`redis-py 8.1` and every other RESP3/RESP2 Sentinel client passed all 13 scenarios in our
compatibility matrix cleanly.

### Bug 2: `nodes.conf` Power-Loss 0-Byte Truncation Risk (`src/cluster.rs:997`)

In both Redis Cluster and Rudis HA, `nodes.conf` stores the node's durable cluster identity:
`currentEpoch`, `configEpoch`, node IDs, replica relationships, and owned slot bitmaps. Losing
`nodes.conf` across a reboot causes a node to rejoin with epoch 0 and forgotten topology — a
classic recipe for cluster confusion.

During our pre-launch durability audit, we noticed `nodes.conf` was written via
`std::fs::write(&tmp)` followed immediately by `std::fs::rename(&tmp, &path)` — without calling
`file.sync_all()` on the temporary file or `fsync`ing the parent directory. On `ext4` and `xfs`
with delayed allocation, a sudden power cut right after `rename` can persist the directory entry
before the file's data blocks hit disk, leaving a **0-byte `nodes.conf`** after reboot.

We replaced the plain write with `aof.rs`'s crash-safe pattern: write temp file →
`file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`. Cluster topology state now carries the
exact same power-loss crash-consistency guarantee as RDB and AOF persistence.

### Bug 3: Docker `-p 9121:9121` Health Probe Rejection (`8fa36c5`)

Rudis exposes `/healthz`, `/readyz`, `/readyz/master`, and Prometheus `/metrics` on port `9121` so
Docker and Kubernetes can probe liveness and route client traffic exclusively to the active master.

The very first time our release pipeline ran a live `docker run -p 6379:6379 -p 9121:9121` smoke
test (`smoke-e2e` in `.github/workflows/release.yml`), `curl http://127.0.0.1:9121/healthz` failed
immediately with exit code 56 (*Connection reset by peer*). Inside the container, `Dockerfile:67`'s
default `CMD` had `--metrics-bind 127.0.0.1` instead of `0.0.0.0`, causing the container's HTTP
listener to reject every host-forwarded connection!

Changing `Dockerfile:67`'s default `--metrics-bind` from `127.0.0.1` to `0.0.0.0` fixed it on the
spot. Both the live `docker run` check and our 3-Pod `kind` Kubernetes `mode=ha`
`kubectl delete pod --grace-period=0 --force` failover smoke test passed end-to-end before a single
external user ever pulled `v0.1.0`.

---

## Takeaways

High availability doesn't have to require a separate Sentinel fleet. By letting replicas vote when
fewer than 3 masters serve slots, speaking the Sentinel discovery protocol natively (over both
RESP2 and RESP3), and exposing role-aware `/readyz/master` HTTP probes, a 3-node Rudis deployment
gives you ~3.4 s automatic failover with zero extra processes and zero lost `WAIT 1` writes. And
when you do scale out to a multi-shard cluster, reusing our stepped userspace CoW snapshot engine
makes Redis 8.4 Atomic Slot Migration smooth and non-blocking without a single `fork()`.

In [Part 5](05-nvme-tiering-and-ai-workloads.md), we go beyond RAM: the economics of DRAM vs. NVMe
SSDs, how Rudis spills cold values to NVMe over `io_uring` without 4 KiB write amplification or RAM
thrashing, how it serves 1–4 MiB vLLM KV-cache blocks at 5.26 GB/s, and how RediSearch BM25 and
multi-shard HNSW vector search deliver 0.71 ms p50 semantic caching.

---

# Part 5: Beyond RAM — NVMe Tiered Storage, HNSW Vector Search, and AI / vLLM Workloads


For most of Redis's history, workloads were predictable: millions of tiny keys (user sessions,
rate-limit counters, leaderboards) that fit comfortably inside DRAM. Modern AI inference
infrastructure turns that assumption upside down. An LLM serving cluster running **vLLM +
LMCache** generates gigabytes of **1–4 MiB KV-cache tensor chunks** that rapidly exhaust GPU HBM
and host DRAM, while agentic pipelines need **sub-millisecond vector similarity lookups** with
metadata pre-filtering to avoid paying an LLM round trip for semantically identical prompts.

Rather than forcing teams to stitch together a separate cache, a separate NVMe spill store, and a
separate vector database, Rudis builds per-shard NVMe tiering and multi-shard HNSW vector search
directly into the same thread-per-core engine. This fifth part starts with the economics of DRAM
versus NVMe SSDs and opens up `src/tiering.rs` to show how Rudis spills cold values over `io_uring`
without blocking hot DRAM traffic, without 4 KiB write amplification, and without RAM thrashing.
We then cover lock-free global `maxmemory` accounting across 16 cores, real vLLM KV-cache
benchmarks, a first-principles walkthrough of RediSearch (inverted indexes + BM25) and HNSW vector
search + quantization inside `src/search.rs`, and three multi-tenant security/OOM bugs we closed
around `v0.1.0`.

---

## Why DRAM Alone Isn't Enough — And Why OS Swap Fails

Look at the economics of any modern cloud VM or bare-metal server: **DRAM costs roughly 10–20×
more per gigabyte than enterprise NVMe SSDs**, and its capacity per socket is tightly bounded.
Meanwhile, a single Gen4 or Gen5 NVMe drive delivers **5–14 GB/s** of throughput and hundreds of
thousands of random IOPS at microsecond-scale latency. For workloads with a hot working set and a
huge cold tail — session caches, feature stores, or LLM prefix KV-caches — keeping every single
cold value pinned in DRAM is pure waste.

So why not just let Linux swap cold memory to NVMe? Because **OS swap is catastrophic for an
in-memory database**:
1. **Thread stalls on page faults:** When a thread touches a swapped-out page, the entire OS thread
   blocks synchronously inside the kernel while the SSD fetches the page. In a thread-per-core
   engine, blocking one worker thread stalls *thousands* of unrelated hot-RAM connections multiplexed
   onto that core!
2. **Double-consuming RAM via page cache:** If you spill cold values using regular buffered file
   I/O instead of `O_DIRECT`, the Linux kernel caches those "cold" file blocks right back in DRAM
   inside the OS page cache — defeating the whole point of spilling them out of RAM.

Rudis's answer is **application-managed, asynchronous `io_uring` NVMe tiering** inside
`src/tiering.rs`.

---

## Per-Shard NVMe Tiered Storage (`src/tiering.rs`)

When Rudis starts with `--maxmemory` and `--tier-path /mnt/nvme/rudis`, each shard opens its own
private NVMe backing file and owns an independent `TierManager`. Just like the RAM path, there is
no shared disk queue and no cross-core lock anywhere on the NVMe path.

```text
  Shard Worker (1 Core, 1 io_uring Ring)
  ──────────────────────────────────────────────────────────────────────────
  Hot Key GET  ──► RudisFlatTable (RAM) ──► CompactStr ──► Reply immediately
                                                           (never waits on NVMe!)

  Cold Key GET ──► RudisFlatTable (RAM) ──► TieredPointer (offset, len)
                         │
                         ▼ (non-blocking io_uring SQE, O_DIRECT)
                   Private NVMe File:
                     ├── SmallBins (4 KiB packed pages, <= 2 KiB values, "TIER" hdr)
                     └── Direct Extents (multi-page aligned, > 2 KiB / 1–4 MiB KV blocks)
                         │
                         ▼ (io_uring CQE arrives; other connections never stalled)
                   RAM < 80%?  ──► Promote to RAM + Reply
                   RAM >= 80%? ──► streaming_reads: stream straight to socket (no promotion!)
```

### Solving 4 KiB Write Amplification with `SmallBins`

High-performance NVMe tiering requires **`O_DIRECT` I/O**, bypassing the OS page cache so cold
values never silently double-consume RAM as page cache. The catch with `O_DIRECT` is that every
read and write must be aligned to `PAGE_SIZE = 4096` bytes. If you spill a 400-byte cold value into
its own 4 KiB disk block, you throw away 90% of your SSD capacity and write bandwidth.

Rudis splits cold records at `SMALL_VALUE_LIMIT = 2048` (`src/tiering.rs:20`):
- **Small cold values (`<= 2 KiB`):** packed together into 4 KiB **`SmallBins`** pages (framed with
  the 4-byte `TIER` magic header) and flushed in batches, keeping SSD space utilization high and
  amortizing IOPS.
- **Large cold values (`> 2 KiB`, such as 1–4 MiB KV-cache blocks):** written directly as aligned
  multi-page extents with zero extra packing copy.

When a value is spilled to NVMe, the key itself stays in RAM inside `RudisFlatTable` and its
16-byte `RudisValue` swaps from `CompactStr` to a compact `TieredPointer` (file offset + byte
length). Because keys stay in RAM, metadata commands (`EXISTS`, `TTL`, `EXPIRE`, `SCAN`) remain
pure RAM operations. Only an actual value read (`GET`) submits an asynchronous `O_DIRECT` read to
the shard's `io_uring` ring, while the core keeps serving hot DRAM requests for every other
connection without missing a beat. `DEL`/`UNLINK` marks dead slab bytes for background GC, and
`BGSAVE` transparently hydrates tiered values into standard RDB records so backups stay 100%
portable.

### Two-Watermark Hysteresis: Stopping RAM Thrashing Dead in Its Tracks

A classic trap in naive tiered stores is **promotion thrashing**. Suppose `maxmemory` is 64 GiB
and RAM is sitting at 99% full. A client reads a cold key from NVMe, the server promotes it back
into RAM, which pushes RAM over 100% and immediately forces *another* key to spill to NVMe —
turning every single read into a read + write storm that burns SSD endurance and tanks throughput.

Rudis prevents thrashing with two distinct watermarks (`src/tiering.rs:47-48`):
1. **`offload_threshold_pct` (default `60%`):** Once RAM passes 60% of `maxmemory`, background
   cooling begins spilling cold values to NVMe and decommitting their RAM pages proactively, well
   before RAM hits the ceiling.
2. **`upload_threshold_pct` (default `80%`):** Once RAM exceeds 80% of `maxmemory`, cold `GET`s
   automatically switch to **streaming reads** (`streaming_reads`) — reading the value from NVMe
   and streaming it straight to the client socket **without re-promoting it into RAM**. Hot keys
   stay hot, cold scans never evict your working set, and SSD write amplification stays flat.

### Lock-Free Global `maxmemory` Across 16 Cores (`CachePadded<ShardRealMem>`)

In a shared-nothing engine, `maxmemory` is a *global* server limit, yet checking memory on every
`SET` cannot afford 7–15 cross-core RPCs. Even trickier: because ingress core 0 allocates a
request's `Bytes` buffer and owning core 5 frees it, individual shards can have **negative** net
allocator deltas!

Rudis solves this with a cache-line-padded array of per-shard atomic counters
(`src/tiering.rs:61-94`):

```rust
pub struct ShardRealMem {
    /// This shard thread's allocated minus freed bytes (`allocator::thread_net_bytes`).
    /// Can be negative when memory allocated on an ingress thread is freed here!
    pub net: AtomicI64,
    /// Bytes held allocated inside this shard's table but reusable right now
    /// (arena holes and slack); subtracted so an eviction counts immediately
    /// without waiting for jemalloc decay.
    pub slack: AtomicI64,
}
```

Each shard updates only its own `CachePadded<ShardRealMem>` slot (64-byte aligned, zero false
sharing) after write batches and cron ticks. Summing `net - slack` across `N` cache lines plus
`unattributed` (recalibrated every 100 ms against jemalloc's process-wide `stats.allocated`) minus
`aof_buffer_bytes` (matching Redis, where AOF buffers don't trigger eviction) gives every shard an
**O(1), lock-free, drift-free** view of global memory — and ensures that evicting or spilling a key
immediately frees headroom even before jemalloc returns dirty pages to the OS.

---

## vLLM / LMCache KV-Cache Offloading in Practice

In LLM inference, computing the Key-Value (KV) attention tensors for a long prompt ("prefill") is
compute-heavy and expensive. **LMCache** offloads prefix KV-cache blocks (typically **1–4 MiB** per
chunk) over standard Redis `SET`/`GET` so multiple vLLM workers can share prefilled prompt states
across requests instead of recomputing attention from scratch.

Two Rudis properties make it a natural fit for this workload:
1. **Zero-copy large values (`CompactStr::Shared(Box<Bytes>)`):** Values `>= SHARE_MIN` are
   reference-counted rather than cloned on `GET`, `BGSAVE`, or replication, avoiding multi-megabyte
   `memcpy` spikes on the hot path.
2. **Thread-per-core bandwidth scaling:** On 4 MiB `SET`s, Rudis reaches **5.26 GB/s** vs. Valkey's
   **5.03 GB/s (1.05×)**. Even from our zero-dependency single-process Python benchmark
   (`examples/lmcache_bench/kv_cache_bench.py`, 8 client threads, 1 MiB KV blocks), Rudis sustains
   **2.77 GB/s `SET` (p50 = 1.80 ms)** and **2.31 GB/s `GET` (p50 = 2.39 ms)**.

For production L2 (RAM) + L3 (NVMe) capacity sizing, Kubernetes HA, and zero-downtime `SIGHUP` TLS
certificate rotation (`3631ea2`), see [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md).

---

## Full-Text Search, HNSW Vector Graphs, and Semantic Caching (`src/search.rs`)

Before looking at how Rudis runs search across shared-nothing shards, let's build a clear mental
model of the two search engines living inside `src/search.rs` — **RediSearch full-text search** and
**HNSW vector search** — and how modern vector databases compress embeddings with quantization.

### 1. RediSearch: Inverted Indexes and BM25
Suppose you have a million product descriptions or agent documents stored in Redis Hashes or JSON.
Scanning every document with a substring match on every query is O(N) — way too slow.

Full-text search solves this with an **inverted index**: instead of mapping `document -> words`,
you tokenize every document at write time and maintain a map from `word -> sorted posting list of
DocIds` (along with term frequencies and field weights). Finding all documents containing both
`"rust"` and `"uring"` becomes a fast intersection of two posting lists.

To rank matching documents by relevance, search engines use **BM25** (Best Matching 25), which
combines three intuitive signals:
- **Term Frequency (TF) with saturation:** A document mentioning `"uring"` 5 times is more relevant
  than one mentioning it once, but mentioning it 500 times shouldn't score 100× higher — BM25
  flattens out diminishing returns.
- **Inverse Document Frequency (IDF):** Rare words (`"memfd_create"`) carry far more weight than
  common words (`"the"`).
- **Document length normalization:** Matching a term in a concise 20-word title scores higher than
  matching it once inside a 10,000-word essay.

Metadata fields (`TAG` for exact-match categories like `@model:{gpt4o}` and `NUMERIC` for range
filters like `@timestamp:[1700000000 +inf]`) build compact lookup sets so queries can pre-filter
candidates before scoring.

### 2. HNSW Vector Graphs and Quantization
Keyword search fails when two prompts mean the same thing using different words (*"reset my
password"* vs. *"I forgot my login credentials"*). Modern AI pipelines convert text into dense
**embedding vectors** (e.g., 64 to 1,536 floating-point numbers) where semantic similarity equals
geometric closeness (`COSINE`, `L2` Euclidean distance, or `IP` inner product).

Finding the exact $k$ nearest neighbors (KNN) by comparing a query vector against every stored
vector takes $O(N \cdot d)$ math — fine for 1,000 vectors, far too slow for 10 million.
**HNSW (Hierarchical Navigable Small World)** solves this by building a multi-layer proximity graph
that behaves like a **skip list / express highway system in high-dimensional space**:
- **Top layers** are sparse long-range highways: search starts at the top and takes huge greedy
  hops straight into the right neighborhood of vector space.
- **Bottom layer (Layer 0)** contains every vector with dense local links: once you drop down to
  Layer 0, a bounded beam search explores the closest neighbors to find the top-$k$ matches in
  roughly $O(\log N)$ distance evaluations.
- Three knobs control the speed/accuracy/memory trade-off: **`M`** (max neighbors per node,
  default `16`), **`EF_CONSTRUCTION`** (search beam width while building the graph, default `200`),
  and **`EF_RUNTIME`** (search beam width at query time, default `10`).

**Why quantization matters for vector memory:** A single 1,536-dimensional `FLOAT32` vector takes
$1536 \times 4 = 6,144$ bytes (6 KiB) *before* graph links — meaning 10 million vectors need
~60 GiB of raw vector memory alone. Vector engines shrink that footprint using **quantization**:
- **Half-precision (`FLOAT16` / `BFLOAT16`):** 2 bytes per dimension (**2× smaller**), virtually
  lossless for modern neural embeddings.
- **Scalar Quantization (`SQ8` / `INT8` / `UINT8`):** maps each float into an 8-bit integer (**4×
  smaller**) with tiny recall impact.
- **Product Quantization (`PQ`) & Binary Quantization (`BQ`):** split vectors into sub-vectors
  mapped to codebook centroids (`PQ`, 8×–32× smaller) or compress each dimension to a single sign bit
  (`BQ`, 32× smaller), trading recall for extreme memory compression (often paired with re-ranking
  the top candidates).

### 3. How Rudis Runs Multi-Shard HNSW & Hybrid Search (`src/search.rs`)

Enabled via `--enable-experimental-commands yes`, Rudis implements `FT.CREATE`, `FT.SEARCH`, full
`TEXT` (BM25) / `NUMERIC` / `TAG` indexing, HNSW vector indexing (`COSINE` / `L2` / `IP`) with
native support for **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, and `UINT8`** vector
element types, `TAG` pre-filtering, and hybrid BM25 + KNN **Reciprocal Rank Fusion (`RRF`)**.

Keeping strictly with the shared-nothing architecture, **each shard maintains its own local HNSW
graph and inverted index over its own keys** (`Hash` / `JSON`). Index inserts on `HSET` stay
completely lock-free on the owning shard — zero global index locks!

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

When a client runs a filtered semantic lookup such as:

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

the coordinating shard fans the query out across all shards in parallel, each shard applies the
`TAG` pre-filter and runs HNSW over its local graph, and the coordinator merges the per-shard
top-`k` heaps. Running our zero-dependency example (`examples/semantic_cache/semantic_cache.py`,
503 indexed 64-dim vectors across 4 shards) delivers **p50 = 0.71 ms** and **p99 = 1.77 ms**
end-to-end.

---

## Hardening Against Multi-Tenant OOMs & Lua Sandbox Escapes

When a single cluster serves caching, KV-cache offloading, and search for multiple teams,
untrusted or buggy client inputs become a first-class reliability threat. Before and right after
tagging `v0.1.0`, our production security and fuzzing audits closed three real-world multi-tenant
vulnerabilities:

### Bug 1: Unbounded Global `SCRIPT_CACHE` Memory Growth (`74ff0d9`)

Rudis caches `EVAL` script source strings by SHA-1 in a process-wide `SCRIPT_CACHE` so subsequent
`EVALSHA` calls avoid resending source code. In production, however, applications sometimes
accidentally interpolate dynamic user IDs or timestamps directly into `EVAL` source text instead of
passing them in `ARGV`. That antipattern generated millions of unique SHA-1 hashes, growing
`SCRIPT_CACHE` without bound until the server OOM'd.

Bounding `SCRIPT_CACHE` with FIFO eviction at **10,000 entries / 64 MiB** fixed it cleanly:
pathological dynamic-`EVAL` traffic stays strictly capped under 64 MiB while hot `EVALSHA` scripts
remain cached.

### Bug 2: Runaway Lua Heap Allocation & Sandbox Escape (`src/scripting.rs`)

`EVAL` and `FCALL` execute embedded Lua 5.4 via `mlua`. Earlier builds initialized VMs with
`Lua::new()` (`StdLib::ALL_SAFE`) and manually stripped `dofile`, `loadfile`, `print`, and `os.*`
(except `os.clock`). Our security audit uncovered two serious gaps:
1. `lua-time-limit` alone cannot stop a script that concatenates gigabytes of strings inside 200 ms
   before the timeout fires.
2. `mlua`'s `StdLib::ALL_SAFE` still exposed `io` (`io.open`/`io.popen`), `package`
   (`package.loadlib`/`require`), and raw binary `load()` (allowing precompiled Lua 5.4 bytecode,
   which can bypass VM safety invariants).

We switched VM creation to `new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8 | MATH
| COROUTINE | OS)` so `IO`, `PACKAGE`, and `DEBUG` are **never loaded into the C Lua state at
all**, wrapped `load` to enforce text-only `"t"` mode, and set a hard **256 MiB**
`set_memory_limit` cap. Runaway scripts now return a clean Lua OOM error instead of triggering the
Linux OOM killer, and `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` verifies that `io`,
`package`, `require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are all blocked in
both `EVAL` and `FCALL`.

### Bug 3: `FT.SEARCH KNN 9223372036854775807` Fuzz-Discovered OOM (`e2e_commands.rs`)

`FT.SEARCH` parses `[KNN <K> @vec $param]` and pre-allocates a top-`K` result heap before scanning
the HNSW graph. Our fuzzer immediately sent `KNN 9223372036854775807` (`i64::MAX`), causing the
parser to attempt an unbounded heap allocation and crash the process. Strictly capping `K` at parse
time before any allocation occurs ensures malformed or adversarial `KNN` queries are rejected
immediately with a clean RESP error and zero excess allocation.

---

## Takeaways

Shared-nothing doesn't stop at DRAM. Extending the same per-shard isolation down to `io_uring` NVMe
files (with `SmallBins` packing, 60%/80% hysteresis watermarks, and cache-padded global memory
accounting) and up to multi-shard inverted indexes and HNSW vector graphs lets one Rudis cluster
serve classic caching, 1–4 MiB vLLM KV-cache offloading, and sub-millisecond semantic caching side
by side.

In [Part 6](06-testing-and-engineering-discipline.md), we pull back the curtain on the 5-layer
verification pyramid that keeps all of this trustworthy: 89 official Redis TCL suites, 7 SDKs,
24/7 chaos soak, 16-minute parallel CI, and 6-minute native multi-arch releases.

---

# Part 6: Testing a Database Like It Owes You Money


Any in-memory database can produce a flattering 5-second `memtier_benchmark` screenshot. Spin up a
few threads, pre-populate a hash map, return `OK` to `SET` and a buffer to `GET`, and the bar chart
will look impressive. The hard part of database engineering is earning the right to be trusted at
3 AM: proving that a `kill -9` never loses an acknowledged write, that a replica never silently
diverges after an atomic slot migration, that an adversarial RESP packet cannot panic a shard, and
that a routine refactor didn't quietly regress `GET` latency by 8%.

In this sixth part of the series, we walk through *why* testing a thread-per-core, `io_uring`-based
Redis-compatible database is uniquely tricky, how we built a **5-layer verification pyramid** to
catch each class of bug, how every commit travels through our `staging` → `ci_nightly.sh` → `main`
promotion pipeline, how we cut full local CI from **85 minutes to ~16–20 minutes** using Linux
network and PID namespaces, and how moving GitHub Actions from QEMU emulation to native ARM64
runners cut multi-arch releases — including live `docker run` and `kind` Kubernetes failover smoke
tests — from **87 minutes to 6 minutes**.

---

## Why Testing an `io_uring` Thread-per-Core Database Is Uniquely Hard

Traditional single-threaded Redis has one huge testing advantage: determinism. Every command runs
to completion on a single event loop in strict arrival order. Once you move to a shared-nothing,
thread-per-core engine running on Linux `io_uring`, four distinct classes of bugs appear that
ordinary unit tests simply cannot see:

1. **Wire-protocol and client-SDK edge cases.** Redis compatibility is not just implementing `GET`
   and `SET`. Real clients speak both RESP2 and RESP3, pipeline arbitrary combinations of commands,
   negotiate `HELLO 3`, parse exact error prefixes, and expect subtle behaviors from `SENTINEL`,
   `CLUSTER`, Lua, and ACLs. A minor framing mistake that passes your own Rust test client can crash
   `redis-py 8` on its very first connection.
2. **Cross-shard concurrency and timing races.** In Rudis, keys are partitioned across cores, and
   multi-key commands or cluster migrations hop across shard mailboxes without global locks. Under
   heavy pipelining or parallel test load, subtle races surface — like a 1 ms deadline rounding skew
   or a message ordering edge case between a local fast path and a remote shard batch.
3. **Crash-recovery and replication durability.** Because Rudis avoids `fork()`, snapshots, AOF
   rewrites, `PSYNC2` full syncs, and Atomic Slot Migration (ASM) all rely on careful in-process
   state machines and deterministic mutation encoding. A bug here rarely fails a single-node test;
   it only shows up when you kill a primary mid-write, restart from AOF, or compare `DEBUG DIGEST`
   between a primary and its replicas hours later.
4. **Silent performance regressions.** At millions of operations per second, performance bugs are
   invisible to functional tests. One accidental `Vec` reallocation, one extra heap allocation on
   the `GET` hot path, or one unintended lock acquisition can shave 5–10% off throughput without
   breaking a single assertion.

No single test suite catches all four failure modes. Unit tests miss wire framing; protocol tests
miss multi-hour races; chaos soaks miss a 6% CPU regression. So instead of relying on one giant
suite, Rudis stacks **five complementary verification layers**.

---

## The 5-Layer Verification Pyramid

| Layer | What Runs | Bugs It Actually Caught |
|---|---|---|
| **1. Rust Unit, E2E & Miri** | 811 unit tests + cross-thread & e2e suites on both `io_uring` and `epoll` + Miri on `compact.rs`/`smallhash.rs` | UB in `unsafe` code, `io_uring` vs. `epoll` edge cases, allocator/lifecycle regressions |
| **2. 89 Unmodified Redis/Valkey TCL Suites** | Data types, Lua, functions, ACLs, eviction, `WAITAOF`, RDB/AOF, `PSYNC2`, Cluster failover, ASM (`scripts/ci_local.sh`) | 3.5 MiB `slowlog` leak (`unit/lazyfree`), `SELECTDB` leaking into ASM streams, 1 ms deadline skew |
| **3. 7-SDK Compatibility Matrix** | `redis-py 8.1`, `go-redis v9.23`, `ioredis 5.6`, `node-redis 5.5`, `valkey-glide 1.3`, `jedis 5.2`, `lettuce 6.5` × 13 scenarios | `redis-py 8` RESP3 `%N` Sentinel map crash, `slave_for` `READONLY` behavior |
| **4. 24/7 Chaos Soak & Fuzzing** | 6-node cluster soak (`soak_cluster.py`) + 1M+2R HA chaos (`soak_ha.py`) + parser fuzzing (`RESP`, `RESTORE`, RDB/AOF, cluster bus) | Failover races, `KNN 2^63` OOM parser bug, replica divergence checks via `DEBUG DIGEST` |
| **5. Automated `memtier` A/B Gate** | `scripts/check_perf_regression.py` compares candidate vs. `origin/main` in interleaved rounds before promotion | Accidental hot-path heap allocations, lock contention, `Vec` doubling slowdowns |

Let's walk through what each layer actually tests and why it earned its place in the pyramid.

### Layer 1: Rust Unit Tests, Dual-Driver E2E, and Miri

The base of the pyramid is fast, deterministic Rust testing: **811 unit tests** covering data
structures, RESP parsing, AOF encoding, cluster state machines, and storage internals, paired with
cross-thread and TCP end-to-end integration suites (`e2e_commands`, `e2e_cluster`,
`e2e_replication`, `e2e_persistence`, `e2e_memory`).

Two details make Layer 1 unusually thorough:

- **Dual I/O driver coverage (`io_uring` + `epoll`).** Rudis runs on Monoio's `io_uring` backend in
  production on modern Linux kernels, and falls back to the legacy `epoll` driver on older kernels
  or restricted containers. Every full CI run executes the release E2E suite on `io_uring` *and* the
  debug/coverage E2E suite on `epoll`. Buffer ownership rules, cancellation behavior, and readiness
  edge cases differ subtly between `io_uring` completion-based I/O and `epoll` readiness-based I/O;
  testing both catches driver-specific bugs before users ever see them.
- **Miri on hand-tuned `unsafe` memory layouts.** As we covered in Part 2, Rudis packs keys and
  small hashes tightly to keep memory overhead below Valkey. Whenever someone touches
  `src/compact.rs` or `src/smallhash.rs`, we run `scripts/miri_compact.sh` and
  `scripts/miri_smallhash.sh` under Rust's Miri interpreter to verify strict provenance, alignment,
  and aliasing rules — catching undefined behavior that might otherwise pass tests on x86_64 and
  only explode under LTO or ARM64.

### Layer 2: 89 Unmodified Redis/Valkey TCL Suites (and the `scripts/tcl_skips/` Discipline)

Writing your own compatibility tests has a built-in blind spot: you naturally test the edge cases
you remembered to implement. The real honesty test for a Redis-compatible database is running
Redis's and Valkey's **own** battle-tested TCL suite — **89 unmodified suites** covering every data
type, Lua scripting, Functions, ACLs, eviction policies, `WAITAOF`, RDB/AOF recovery, `PSYNC2`
replication, Cluster failover, and Atomic Slot Migration (ASM).

These suites have repeatedly caught subtle bugs that our own tests missed:
- A **3.5 MiB per-entry `slowlog` memory leak** surfaced by `unit/lazyfree` (covered in Part 2).
- A **`SELECTDB` command leaking into ASM migration streams**, breaking slot import consistency.
- A **1 ms deadline rounding skew** that only manifested when multiple suites ran concurrently
  under tight CPU scheduling.

Borrowing an upstream test suite is only honest if you refuse to cheat when tests fail. That is why
Rudis enforces the **`scripts/tcl_skips/` discipline**: every skipped test lives in
`scripts/tcl_skips/` with a written comment directly above it explaining the **architectural**
reason it does not apply — for example, tests that `kill` a forked `BGSAVE` child process (Rudis
has no `fork()`), or tests for unreleased Redis types (`ARSET`). If a test fails because Rudis's
behavior is wrong, it is never skipped; it stays red until fixed.

### Layer 3: Real Clients Catch Real Wire Bugs (7-SDK Compatibility Matrix)

The official TCL suites are indispensable, but they have one major limitation: they speak RESP2
through Redis's custom TCL client. Production applications don't use TCL — they use opinionated,
battle-hardened client libraries that negotiate RESP3 by default, pool connections aggressively,
cache cluster topology, and run Sentinel discovery state machines.

To close that gap, we maintain `scripts/client_compat/run.py`, which runs **13 end-to-end
scenarios** against **7 mainstream SDKs** across four ecosystems:

- **Python:** `redis-py 8.1`
- **Go:** `go-redis v9.23`
- **Node.js:** `ioredis 5.6`, `node-redis 5.5`
- **Java:** `jedis 5.2`, `lettuce 6.5`
- **Valkey official Rust-backed client:** `valkey-glide 1.3`

This matrix paid for itself immediately. The very day we added built-in Sentinel HA to the matrix,
`redis-py 8.1` blew up on connect: it negotiates RESP3 by default and expects `SENTINEL` discovery
entries as RESP3 `%N` maps rather than RESP2 `*2N` flat arrays. It also exposed subtle `slave_for`
`READONLY` expectations. Fixing the RESP3 map encoding took 6 lines of Rust — and saved every
future Python user from hitting a crash on day one.

### Layer 4: Adversarial Parser Fuzzing & 24/7 Continuous Chaos Soak

Functional tests check what happens when everything goes right (or fails politely in a scripted
way). Layer 4 checks what happens when inputs are hostile and nodes die unpredictably for hours on
end.

- **Adversarial parser fuzzing (`scripts/run_fuzz_tests.sh`):** Runs `cargo test --test
  test_fuzz_parsers` to hammer Rudis's `RESP` (RESP2/RESP3), `RESTORE`, RDB/AOF, JSONPath,
  RediSearch query, and cluster bus parsers with thousands of mutated frames, truncated buffers, and
  extreme integer lengths. The invariant is simple: **zero panics, zero OOM crashes**. This layer
  caught a classic parser vulnerability where a crafted `KNN 2^63` vector query attempted to
  pre-allocate an absurd buffer before bounds-checking.
- **1M+2R HA chaos (`scripts/soak_ha.py`):** Continuously drives reads and `WAIT 1` writes against a
  3-node built-in Sentinel HA topology while repeatedly killing primaries and verifying automatic
  failover, `/readyz/master` readiness transitions, and zero lost acknowledged writes.
- **24/7 continuous 6-node cluster soak (`scripts/soak_continuous.sh` + `scripts/soak_cluster.py`):**
  Rather than running soak tests once before a release, Rudis runs a continuous soak daemon in the
  background that follows `origin/main`. Every **6-hour segment**, `soak_continuous.sh` fetches the
  latest `origin/main`, builds it in its own detached git worktree, and launches a 6-node cluster
  under continuous `memtier` traffic plus periodic chaos events.
  - To ensure the soak never interferes with local CI or benchmarks (and vice versa), it is pinned
    to dedicated physical cores **24–31 (CCX 3)**, which CI and perf A/B explicitly leave alone.
  - At the end of every 6-hour segment, it parses `report.md` and records a pass/fail verdict
    checking: zero anomalies, **zero lost counter increments**, zero large-value checksum
    mismatches, exact **`DEBUG DIGEST` equality** across every primary/replica pair, last-hour probe
    p99 latency, and the post-warmup `used_memory` trend in MB/h (catching slow memory leaks that
    would never show up in a 10-minute test).

### Layer 5: Automated `memtier` A/B Regression Gate (`--perf-ab`)

Performance regressions are notoriously hard to gate in CI because absolute throughput numbers drift
with kernel updates, CPU turbo boost thermals, and background host load. Comparing today's build
against a static JSON number from last month produces either constant false alarms or thresholds so
loose they miss real 10% regressions.

Rudis solves this with `scripts/check_perf_regression.py` (invoked via
`scripts/ci_local.sh --perf-ab <base> <tip>`), which runs an **automated interleaved A/B test**
between the candidate commit and `origin/main`:

1. **Alternating launches eliminate host drift.** Both binaries are built in clean worktrees and
   launched back-to-back in alternating order (A then B, then B then A), waiting between launches
   until background host activity settles. Any thermal or OS drift hits both builds equally.
2. **CPU-time mode (`--cpu`) beats raw throughput noise.** Raw throughput can easily swing 10–40%
   CV on a shared development box. In `--cpu` mode, the gate instead measures the server's total
   CPU time (`user + sys`) to execute a fixed number of `SET` and `GET` requests, taking the
   minimum of three runs per launch across **6 to 24 alternating rounds** until the per-round mean
   is at least two standard errors away from the **5% regression threshold**
   (`--max-cpu-increase-pct`). Even on a moderately busy machine, this cleanly resolves **2–3%
   regressions** — catching accidental hot-path heap allocations, lock contention, or `Vec`
   doubling slowdowns before they ever reach `main`.
3. **Explicit `INCONCLUSIVE` verdicts.** If host contention keeps variance too high to make a
   statistically sound call (e.g., >8% CV in throughput mode), the gate refuses to rubber-stamp the
   build and reports `INCONCLUSIVE` instead of guessing.

---

## How a Commit Reaches `main`: The Staging-to-Main Promotion Pipeline

Developers never push straight to `origin/main`. Every change flows through an automated,
multi-stage gate where fast checks protect developer velocity and heavy verification runs
asynchronously overnight before `main` moves forward:

```text
  Developer Commit(s)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. Local Pre-Push Gate: scripts/ci_local.sh --pre-push              │
  │    Per-commit: cargo fmt, clippy (both feature sets),               │
  │                811 unit tests, compile all test targets (~1m/commit)│
  └─────────────────────────────────────────────────────────────────────┘
         │  (exit 0)
         ▼
  git push origin staging
         │
         ├──────────────────────────────────────────────┐
         ▼                                              ▼
  ┌──────────────────────────────────────────┐   ┌────────────────────────────┐
  │ 2a. Nightly Cron: scripts/ci_nightly.sh  │   │ 2b. GitHub Actions CI      │
  │                                          │   │     (.github/workflows/    │
  │  • Full local CI (~16–20 min):           │   │      ci.yml) on same SHA   │
  │    Build once → 5 parallel lanes in      │   └────────────────────────────┘
  │    Linux net/PID namespaces:             │                 │
  │     [1] release (io_uring unit+e2e)      │                 │
  │     [2] coverage (debug epoll+llvm-cov)  │                 │
  │     [3] tcl-core                         │                 │
  │     [4] tcl-repl                         │                 │
  │     [5] tcl-persist-cluster              │                 │
  │  • Perf A/B gate (--perf-ab vs main):    │                 │
  │    interleaved memtier / CPU A/B check   │                 │
  └──────────────────────────────────────────┘                 │
         │  (100% pass)                                        │ (completed success)
         └──────────────────────┬──────────────────────────────┘
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Fast-Forward Promotion: git push origin <sha>:main               │
  │    (refused unless main is a strict ancestor of <sha>)              │
  └─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. 24/7 Continuous Cluster Soak: scripts/soak_continuous.sh         │
  │    Back-to-back 6h segments of 6-node soak_cluster.py on CCX 3      │
  └─────────────────────────────────────────────────────────────────────┘
```

If `ci_nightly.sh` fails on a commit, it writes a `FAILED-<sha>` summary (tailing the last 40 lines
of the log) into `$HOME/ci-nightly/` so it is the first thing you see the next morning, and
`origin/main` stays untouched on the last known-good commit.

---

## Cutting Local CI from 85 Minutes to ~16–20 Minutes

A test suite that takes 85 minutes gets bypassed. Earlier in Rudis's life, running the full build,
Rust E2E suites, coverage report, and all 89 Redis TCL suites serially took nearly an hour and a
half — far too slow to run regularly, and painful when debugging a late-stage failure.

We cut `scripts/ci_local.sh` down to **16–20 minutes** through three concrete engineering changes:

1. **Clean worktree, `flock` serialization, and build-once fan-out:** `ci_local.sh` checks out the
   target revision into a dedicated detached worktree (`target/ci-worktree`) protected by `flock`
   so it never touches your active working directory. It compiles the release binary, release test
   executables (sorted longest-running first: `e2e_replication`, `e2e_persistence`, `e2e_memory`,
   `e2e_commands`, `e2e_cluster`), and the `cargo-llvm-cov` coverage build up front, then fans out
   **5 concurrent lanes**: `release` (`io_uring` unit + cross-thread + E2E), `coverage` (debug
   legacy `epoll` driver + coverage report), `tcl-core`, `tcl-repl`, and `tcl-persist-cluster`.
2. **Linux network + PID namespaces on disjoint CPU cores:** Running five Redis test suites in
   parallel on a single host used to be a nightmare of hardcoded TCP port collisions and `pkill`
   accidentally killing sibling lanes' servers. `ci_local.sh` solves this with two lightweight
   namespace wrappers:
   - `netns()` (`unshare -rn`) gives each Rust E2E binary its own private loopback network
     namespace so fixed ports never clash, while keeping host PIDs distinct so parallel release and
     coverage runs never collide on `/tmp/*_<pid>` temp paths.
   - `tcl_netns()` (`unshare -rnpf --mount-proc`) gives each TCL lane both a private network
     namespace *and* a private PID namespace, pinned to disjoint physical CPU cores. Cross-lane
     interference vanished completely, orphaned `redis-cli` or `rudis` processes are automatically
     reaped by the kernel the instant a lane exits — and running under realistic multi-core
     contention even surfaced real timing bugs (like that 1 ms deadline rounding skew) that slow
     serial runs had masked.
3. **Change-aware series gating:** When running `--series` or `--pre-push`, `ci_local.sh` inspects
   what actually changed: docs-only commits skip heavy test lanes, workflow-only commits run YAML
   validation, and `--perf-ab` only triggers when `src/` changed (with `CI_FULL=1` available to
   force everything).

---

## Cutting Multi-Arch Releases from 87 Minutes to 6 Minutes (with Live `kind` Verification)

Shipping a database isn't just passing unit tests — it's proving that the exact binaries, Docker
images, and Helm charts a user copies from `README.md` actually work on both `x86_64` and `ARM64`.

When we first added multi-arch (`linux/amd64` + `linux/arm64`) GHCR Docker publishing to
`.github/workflows/release.yml`, it used QEMU user-mode emulation to compile Rust for `arm64` on an
`x86_64` runner. It worked — and took **1 hour 26 minutes and 49 seconds**. Waiting nearly an hour
and a half for every tag makes hotfixes miserable.

Switching `release.yml` to **native GitHub runners** (`ubuntu-22.04` for `x86_64-linux-gnu` and
`ubuntu-24.04-arm` for `aarch64-linux-gnu`) turned that 87-minute marathon into a **6 minute 32
second** pipeline:

1. **`build` (parallel, ~4m20s):** Compiles fat-LTO release binaries natively on `x86_64` and
   `ARM64` in parallel and packages `.tar.gz` + `.sha256` release assets.
2. **`release` (12s):** Extracts the version's changelog section from `CHANGELOG.md` and publishes
   the GitHub Release.
3. **`docker-build` + `docker-merge` (~45s cached) & `helm` (11s):** Builds `linux/amd64` and
   `linux/arm64` images natively, merges them into a unified OCI multi-arch index on `ghcr.io` via
   `docker buildx imagetools create`, and pushes the OCI Helm chart to
   `oci://ghcr.io/warrenzhu25/charts/rudis`.
4. **`smoke-e2e` (1m03s):** Runs the *exact* user-facing commands from `README.md` on a fresh
   runner before declaring the release healthy:
   - Pulls `ghcr.io/warrenzhu25/rudis:v0.1.0`, runs `docker run -p 6379:6379 -p 9121:9121`, and
     verifies non-root UID `1000`, `SET`/`GET` on port 6379, and HTTP 200 on `/healthz`, `/readyz`,
     and `/metrics`.
   - Spins up a live **`kind` Kubernetes cluster**, runs `helm install` directly from our published
     OCI chart in both `standalone` mode and **3-Pod `mode=ha`**, then force-deletes the primary
     (`kubectl delete pod rudis-ha-0 --grace-period=0 --force`) and asserts automatic replica
     promotion, `/readyz/master` readiness flip, and zero lost `WAIT 1` writes.

That `smoke-e2e` job paid for itself on its very first run: it immediately caught a `Dockerfile`
bug where `--metrics-bind 127.0.0.1` prevented Docker port-forwarding and Kubernetes probes from
reaching `/metrics` and `/healthz` from outside the container — catching it before anyone outside
the repo ever pulled the image.

---

## Takeaways

Testing is not a phase you bolt on after the engine works — it *is* the product. Stacking Rust unit
tests + Miri, dual-driver E2E, 89 unmodified Redis/Valkey TCL suites, 7 real client SDKs, 24/7
chaos soaks, interleaved `memtier`/CPU A/B gates, and live `docker run` + `kind` failover smoke
tests turns every ambitious refactor from a gamble into a routine check.

Ready to contribute your first PR? Head to [Part 7: Contributor's Map — Codebase Layout, Adding a
Command End-to-End, and Invariants](07-contributing-guide-and-codebase-map.md).

---

# Part 7: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants


Parts 1–6 explained *why* Rudis is built the way it is — from its thread-per-core `io_uring` engine
and 40-byte hash entries to fork-less snapshots, built-in HA, NVMe tiering, and its 5-layer test
pyramid. This seventh chapter is designed to get your hands on the keyboard.

Whether you want to fix a subtle bug, implement a missing Redis command (like Issue #1 `CONFIG GET`
or Issue #2 `CLUSTER MYSHARDID`), or shave nanoseconds off a hot path, reading a large systems
codebase cold can feel intimidating. Here is the exact mental model, end-to-end command trace,
module map, 6-step wiring checklist, and set of engineering invariants you need to land a clean
first PR.

---

## Guided Tour: The Lifecycle of a Single Command

The fastest way to understand Rudis's codebase is to follow a single request from the moment its
bytes arrive on a TCP socket to the moment its reply leaves the NIC.

Imagine a client sends either a single `SET foo bar` or a pipelined `MGET k1 k2` (where `k1` lives
on Shard 0 and `k2` lives on Shard 3). Here is the exact path those bytes take through `src/`:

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
  │     src/aof.rs, replication.rs │  │     (inline ≤30 B, zero alloc)  │
  │     Deterministic re-encoding  │  └─────────────────────────────────┘
  │     (`command_to_resp`)        │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 Write & Flush    │
                                      │    src/connection/resp_write.rs │
                                      │    Batched io_uring socket write│
                                      └─────────────────────────────────┘
```

Let's unpack what happens at each hop — and *why* the boundary is drawn where it is:

1. **Socket read (`src/connection/client_loop.rs`):** Each accepted TCP connection is owned by one
   pinned shard thread running a Monoio async task. Reading from the socket yields a contiguous
   byte buffer without any cross-thread locking.
2. **Zero-copy parsing (`src/resp.rs` and `src/resp/`):** The parser decodes RESP2, RESP3, or
   Memcached frames directly into `enum Command` variants, slicing `Bytes` views over the read
   buffer instead of allocating a fresh `String` per argument. Invalid arity or malformed syntax is
   rejected right here before any shard work is scheduled.
3. **Pipeline squashing (`src/connection/squash.rs`):** If a client sends 32 commands in one TCP
   packet, sending 32 separate cross-core messages would drown the inter-shard mailboxes in atomic
   traffic. `squash.rs` inspects each command (checking `is_special_pipeline_cmd` for commands like
   `MULTI`/`EXEC`, `BLPOP`, `SUBSCRIBE`, `SELECT`, or `WAIT` that act as pipeline barriers) and
   folds normal commands into per-shard `remote_batches`, dispatching one batch per destination
   shard instead of one message per command.
4. **Routing (`src/router.rs` and `src/connection/cmd_meta.rs`):** `cmd_meta.rs` extracts the
   command's key(s), and `router.target_shard_and_hash(key)` computes both the hash and the owning
   shard index. If the key belongs to the *current* shard thread, execution stays completely local;
   if it belongs to another shard, `router.rs` sends it over the lock-free cross-shard mesh
   (`execute_remote*`). For cross-shard multi-key operations like `MGET k1 k2`, the router fans out
   sub-requests to Shard 0 and Shard 3 and coordinates consistency with `XShardWriteGuard` seqlocks.
5. **Shard execution & table lookup (`src/shard.rs` → `src/table.rs` & `src/table/`):** Each core
   owns its own `ShardDb` (`src/shard.rs`), which runs a single-threaded actor loop over
   `ShardMessage`s and owns its `RudisTable` / `RudisFlatTable` (DashTable) exclusively — no
   `RwLock`, no `Mutex`, no false sharing. Type-specific operations live in focused submodules under
   `src/table/` (`string.rs`, `hash.rs`, `list.rs`, `set.rs`, `zset.rs`, `stream.rs`, `bitmap.rs`,
   `hyperloglog.rs`).
6. **Deterministic AOF & replication (`src/aof/encode.rs`, `src/aof.rs`, `src/replication.rs`):**
   Every mutating command is re-encoded into its deterministic wire form via `command_to_resp`
   before being appended to the AOF buffer and shipped to replicas.
7. **Compact reply & batched write (`CompactResp` → `src/connection/resp_write.rs`):** Remote
   shards return results in a 64-byte `CompactResp` enum that stores replies up to 30 bytes inline
   (so `OK`, integers, simple errors, and short bulk strings require zero heap allocation across
   cores). Finally, `resp_write.rs` encodes the reply in RESP2 or RESP3 format into the
   connection's write buffer and flushes the entire pipeline batch back to the client in a single
   `io_uring` write submission.

Once you internalize that 7-step flow, the entire repository becomes predictable.

---

## Module Map: Finding Your Way Around `src/`

Keeping the vertical flow above in mind, you can locate any subsystem in seconds:

| Module(s) | Responsibility | Typical PRs |
|---|---|---|
| `src/main.rs`, `src/server.rs` | CLI parsing, shard thread pinning, `io_uring`/epoll boot, cron ticks, `SIGHUP` TLS reload | New startup flag or background maintenance task |
| `src/config.rs`, `src/connection/config.rs` | `rudis.conf` parsing, `CONFIG GET/SET/REWRITE`, `CONFIG_SET_DIRECTIVES` | Adding or fixing a config knob (e.g. Issue #1) |
| `src/resp.rs`, `src/resp/` | Zero-copy RESP2/RESP3/Memcached parser (`spec.rs`, `parse/`) & `enum Command` | Adding a command variant or parsing new flags |
| `src/command_info.rs`, `src/command_docs.rs`, `src/connection/cmd_meta.rs` | `COMMAND` / `INFO` / `DOCS` metadata, key extraction (`cmd_single_key`, `for_each_cmd_key`) | Registering metadata & key specs for a new command |
| `src/connection/client_loop.rs`, `squash.rs`, `resp_write.rs` | Socket read/write loop, pipeline squashing (`remote_batches`), RESP2/RESP3 reply encoding | Batching fast paths, RESP3 framing, client limits |
| `src/router.rs` | Key hashing (`target_shard_and_hash`), cross-shard mesh (`execute_remote*`), `XShardWriteGuard` seqlock | Multi-key or cross-shard orchestration |
| `src/shard.rs` | Per-shard actor loop (`ShardDb`, `ShardMessage`), 64-byte `CompactResp`, command dispatch | Wiring a `Command` into shard execution |
| `src/table.rs`, `src/table/`, `src/compact.rs`, `src/packedset.rs`, `src/zindex.rs` | `RudisFlatTable` (DashTable), `CompactKey` (24 B), `CompactStr` (16 B), data types, LRU/LFU | Data-structure commands, TTLs, memory layout (Issue #5) |
| `src/aof.rs`, `src/aof/encode.rs`, `src/redis_rdb.rs` | RDB v11 save/load, AOF persistence, deterministic mutation encoding (`command_to_resp`) | Any new mutating command or RDB/AOF change |
| `src/replication.rs` | `PSYNC2`, parallel full sync, dual-channel replication, `RdbSpool` (`memfd_create`), `WAIT`/`WAITAOF` | Replication protocol or failover sync (Issue #4) |
| `src/cluster.rs`, `src/asm.rs` | Gossip, `CLUSTER *`, `MOVED`/`ASK`, ASM (`CLUSTER MIGRATION`), built-in Sentinel HA | Cluster commands & HA (Issues #2, #3) |
| `src/scripting.rs`, `src/acl.rs`, `src/acl_categories.rs`, `src/telemetry.rs` | Lua 5.4 VM & Functions, ACL rules & categories, `/metrics` & `/healthz`/`/readyz` probes | Scripting, security, HTTP observability |
| `src/tiering.rs`, `src/search.rs`, `src/vector.rs` | Per-shard NVMe tiering (`TierManager`), multi-shard HNSW vector & full-text search (`FT.*`) | Tiered storage or AI/vector features |

---

## Walkthrough: Adding a Redis Command End-to-End

To make this concrete, imagine you are implementing either a key-less cluster subcommand like
`CLUSTER MYSHARDID` (Issue #2) or a brand-new single-key mutating command. Every command touches
the same **six checkpoints** in order:

### Step 1 — Parse the Wire Command (`src/resp.rs` & `src/resp/`)
Add a variant to `enum Command` (or extend an existing subcommand enum like `ClusterSubcommand`)
and wire its parsing in `parse_command` / `build_command`.

**Gotcha to avoid:** Always validate arity and argument types up front using Redis's exact error
wording (`ERR wrong number of arguments for '<cmd>' command`, `ERR value is not an integer or out
of range`, etc.). Official Redis TCL suites and several SDKs assert exact error prefixes, not just
that an error was returned.

### Step 2 — Register Metadata, Key Specs, and ACLs (`src/connection/cmd_meta.rs`, `src/command_info.rs`, `src/acl.rs`)
Once the parser recognizes your command, wire its metadata so every subsystem agrees on what it is:
- In **`src/connection/cmd_meta.rs`**, add your variant to `cmd_single_key` / `cmd_primary_key` /
  `for_each_cmd_key` (if it operates on keys) and its command-name / flag helpers. This drives
  both shard routing and per-key ACL permission checks.
- Check **`src/command_info.rs`** and **`src/acl_categories.rs`** (`scripts/gen_command_docs.py`
  and `scripts/gen_acl_categories.py` generate the Valkey command table and ACL categories). Because
  `command_info.rs` dynamically probes `crate::resp::build_command` to discover which upstream
  commands Rudis parses, standard Redis/Valkey commands automatically appear in `COMMAND`,
  `COMMAND INFO`, `COMMAND DOCS`, and ACL categories (`@read`, `@write`, `@keyspace`, `@admin`) as
  soon as the parser supports them — just verify that your command's flags (`readonly`, `write`,
  `fast`, `noscript`) and ACL categories match expectations.

### Step 3 — Route and Execute (`src/connection/`, `src/router.rs`, `src/shard.rs`, `src/table.rs`)
Pick the execution path that matches your command's scope:
- **Single-key command:** Route via `router.target_shard_and_hash(key)`, dispatch through `ShardDb`
  in `src/shard.rs`, and implement the data-structure logic on `RudisTable` (in `src/table.rs` or
  the matching `src/table/<type>.rs` submodule). If it is a hot single-key command, check whether it
  can participate in `src/connection/squash.rs` without flushing `remote_batches` (and if it changes
  connection state or blocks, add it to `is_special_pipeline_cmd` so the squasher flushes before
  running it).
- **Key-less server or cluster command (like `CLUSTER MYSHARDID`):** Handle it directly in
  `src/connection/command.rs` / `src/connection/local_command.rs` or `src/cluster.rs` without hopping
  across shard mailboxes.
- **Multi-key command:** Check Rudis's `cross-shard-strict` semantics (documented in
  [`docs/differences.md`](../differences.md)) and batch remote keys per shard using
  `router.execute_remote_many` or `squash.rs` folding rather than issuing sequential one-key-at-a-time
  round trips.

### Step 4 — Encode Mutations Deterministically for AOF & Replication (`src/aof/encode.rs`)
This is the single most important rule for write commands: **Rudis has no generic fallback
serializer for AOF or replication.**

Every mutating command must have an explicit arm in `command_to_resp` (`src/aof/encode.rs`) that
re-encodes the command into its **deterministic** effect on state. For example:
- A relative TTL like `SET k v EX 10` must be encoded with an absolute timestamp
  (`PEXPIREAT <ms>`) so replaying the AOF an hour later does not revive an expired key.
- A non-deterministic command like `SPOP myset` must be encoded as `SREM myset <removed_member>` so
  replicas remove the exact same element as the primary.

If you forget this step, standalone unit and E2E tests will happily pass — while AOF restart tests
and replication `DEBUG DIGEST` checks will silently diverge!

### Step 5 — Respect RESP2 vs. RESP3 (`src/connection/resp_write.rs`)
Whenever your command returns a map (`%N`), set (`~N`), floating-point double (`,`), or null
(`_\r\n` in RESP3 vs. `$-1\r\n` in RESP2), check `CURRENT_CLIENT_RESP3` in
`src/connection/resp_write.rs`. Getting this right ensures RESP3-by-default SDKs like `redis-py 8`
and `valkey-glide` decode your command's reply natively instead of raising a protocol error.

### Step 6 — Test at the Right Layer
Write tests proportional to the change:
- Add fast, focused unit tests in the module's `tests.rs` (e.g., `src/resp/tests.rs`,
  `src/table/tests.rs`, `src/aof/tests.rs`).
- Add an end-to-end TCP test in `tests/e2e_commands.rs` (or `tests/e2e_cluster.rs` /
  `tests/e2e_replication.rs` / `tests/e2e_persistence.rs`).
- If upstream Redis has a TCL suite covering the feature, run that exact suite against your release
  build (command below) to verify edge cases you may not have thought of.

---

## Five Engineering Invariants That Reviewers Strictly Enforce

Understanding *why* these five rules exist will save you multiple review round trips:

1. **Never block a Monoio shard event loop.** Every shard thread multiplexes hundreds or thousands
   of client connections cooperatively on one `io_uring`/epoll loop. Calling `std::thread::sleep`,
   blocking `std::net` I/O, or synchronous disk I/O inside a shard task stalls every other client
   pinned to that core — destroying p99 tail latency across the shard. Always use
   `monoio::time::sleep` and Monoio's async I/O primitives.
2. **Document every `unsafe` block with `// SAFETY:`.** The crate enables
   `#![deny(clippy::undocumented_unsafe_blocks)]`, so `cargo clippy` fails any `unsafe` block
   without a clear safety proof explaining the invariants that make it sound. If your PR touches
   `src/compact.rs` or `src/smallhash.rs`, also run `scripts/miri_compact.sh` or
   `scripts/miri_smallhash.sh` to prove there is zero undefined behavior.
3. **Protect compile-time struct sizes.** `RudisEntry == 40 B`, `RudisValue == 16 B`,
   `CompactKey == 24 B`, and `CompactResp == 64 B` are enforced by compile-time assertions. Those
   budgets are hard-won: adding just 8 bytes to `RudisEntry` adds **+80 MB** of RAM overhead across
   10 million keys, and growing `CompactResp` past 64 bytes spills it across a second CPU cache line
   on every cross-shard reply.
4. **Never hide a real bug in `scripts/tcl_skips/`.** Skip entries are strictly reserved for
   documented architectural differences (such as Rudis having no `fork()`), with an explicit comment
   above the entry explaining why. A failing TCL test for a supported feature is a bug to fix, not
   a skip to add.
5. **One logical change per commit, with Conventional Commit headers.** Keep commits focused and
   bisectable (`feat(cluster): ...`, `fix(commands): ...`, `perf(table): ...`). Because
   `ci_local.sh --pre-push` validates every commit in your branch individually, clean atomic commits
   keep both `git bisect` and pre-push verification fast and painless.

---

## Your Local Dev & Verification Loop

Work from the fastest feedback loop outward — don't wait 20 minutes for full CI when a 10-second
check catches a typo:

```bash
# 1. Fast inner loop (~10 seconds: formatting, clippy, 811 unit tests)
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. Targeted end-to-end TCP tests
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. Run a single official Redis TCL suite against your release build
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. Run the exact pre-push gate before opening your PR
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

> **Tip:** `e2e_*` integration binaries bind fixed local ports within a single test binary, which
> is why `e2e_replication` (and other `e2e_*` suites) are run with `--test-threads=1` when invoked
> directly via `cargo test`. When you run `scripts/ci_local.sh`, it wraps each test binary in its
> own Linux network namespace (`unshare -rn`) so multiple binaries can safely run in parallel.

---

## Ready to Pick Up Your First Issue?

Browse [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) and
[`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) on GitHub. **Issue #1**
(`CONFIG GET` gaps) and **Issue #2** (`CLUSTER MYSHARDID`) are self-contained, well-scoped first
PRs that exercise the exact workflow above without requiring deep storage-engine changes — and as
soon as you open your PR, the automated PR Pre-Review workflow and CI will check your branch
automatically.

---

# Part 8: Profiling & Optimizing Every Subsystem with Linux `perf`


Benchmarking only `SET` and `GET` hides half of a real database. It is easy to tune a key-value
fast path until it saturates a 10 Gbps link, only to discover in production that `BGSAVE` doubles
memory usage, `PUBLISH` stalls under fan-out, or a vector query crawls at a few thousand QPS.

Once Rudis `v0.1.0` shipped, we ran a systematic audit across **every remaining user-facing
subsystem**: RDB snapshots (including 8-process single-VM Valkey), AOF persistence, Pub/Sub and
Sharded Pub/Sub, RediSearch and HNSW vector search, Lua scripting, Streams, JSON, probabilistic
data structures, blocking `BLPOP`, and ACL / TLS 1.3. We tested head-to-head against **Valkey
8.1.9** and **Dragonfly v1.39.0**.

Wherever Rudis trailed, we refused to guess. Instead, we ran a tight engineering loop: capture a
CPU profile with Linux `perf`, read the exact Rust symbols burning cycles, understand *why* the
hardware was spending time there, fix the root cause, and verify with a paired A/B benchmark.
Across five profiling cycles, two lagging subsystems — **Pub/Sub** and **RediSearch / HNSW** —
turned into **2.1×–21.9× speedups**, overtaking both competitors on fan-out, vector search, full-text
search, and even total memory footprint.

---

## Methodology: Clean Cores and Zero-Loss `perf` on Cloud VMs

Performance numbers are only as trustworthy as the harness that produces them. Every benchmark in
this article runs on a **16+ physical-core Linux VM** with strict physical-core isolation: **cores `8–15`** are
pinned exclusively to the database server, while **cores `0–7`** run the load generators.

Why separate server and client onto disjoint physical cores? Two reasons. First, sharing a physical
core's SMT siblings (hyperthreads) lets the benchmark client compete with the database for L1/L2
caches, execution ports, and branch predictors, distorting both throughput and tail latency. Second,
without pinning, the Linux scheduler migrates hot shard threads across cores, invalidating per-core
caches and masking real cross-shard contention.

When a workload underperformed, we profiled the server in place using:

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

Notice the event flag: **`-e task-clock:u`** rather than the default hardware `cycles` counter. On
most cloud VMs, `kernel.perf_event_paranoid = 2` (or virtualized PMUs) blocks unprivileged access to
hardware performance counters. `task-clock:u`, by contrast, is a kernel software timer that fires
strictly while the target threads are scheduled in user space. At 999 Hz (chosen intentionally to
avoid lock-step aliasing with 1,000 Hz kernel ticks), it works out of the box without root
privileges, collects thousands of exact Rust call stacks with **zero lost samples**, and points
straight at the offending function.

---

## Full-Subsystem Baseline: Where Rudis Already Led

Before touching a single line of hot-path code, our new subsystem suites
([`rdb_snapshot.md`](../benchmarks/rdb_snapshot.md), [`aof_persistence.md`](../benchmarks/aof_persistence.md),
[`subsystems.md`](../benchmarks/subsystems.md)) established where Rudis's thread-per-core `io_uring`
architecture already won decisively:

| Subsystem (8 Physical Cores) | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | Rudis Headline |
|---|---:|---:|---:|---|
| **RDB Active `BGSAVE` CoW Spike** (1M × 1 KB) | **+52.5 MB (+4.8%)** | +224 MB (1×8) / **+941 MB (8×1!)** | +729 MB (RDB) / +29 MB (DFS) | **18× smaller CoW spike** than 8-proc Valkey; 90.5% write retention |
| **AOF `everysec` / Cold Replay** (500K × 1 KB) | **520.5K/s · 0.54 s** | 235.2K/s · 7.63 s | Unsupported | **2.21× write, 2.92× active rewrite, 14.2× faster cold replay** |
| **Lua `EVAL` / `EVALSHA` / `FCALL`** (P8) | **332K / 342K / 341K /s** | 299K / 328K / 346K /s | 134K / 142K / N/A | **2.4× Dragonfly**, beats Valkey on `EVAL`/`EVALSHA` |
| **Streams `XADD` / `XREAD`** (P16) | **1.41M / 894K /s** | 322K / 189K /s | 1.13M / 250K /s | **4.4–4.7× Valkey**, **3.57× Dragonfly** on `XREAD` |
| **JSON `JSON.SET` / `JSON.GET`** (P16) | **1.67M / 1.91M /s** | Unsupported | 22.9K / 22.0K /s | Multi-million ops/s native JSON |
| **HyperLogLog `PFADD` / `PFCOUNT`** (P16) | **1.63M / 2.27M /s** | 728K / 949K /s | 1.47M / 476K /s | **2.2–2.4× Valkey**, **4.78× Dragonfly** on `PFCOUNT` |
| **Probabilistic (`BF`/`CMS`/`TOPK`, P16)** | **2.24M–2.50M /s** | Unsupported | Unsupported | All >2.2M ops/s on 8 cores |
| **ACL & TLS 1.3 Overhead** (P16) | **1.05M → 1.12M / 1.13M /s** | — | — | Negligible overhead at >1M ops/s |

Two architectural advantages stand out immediately in that table:

1. **Forkless snapshots vs. Copy-on-Write storms.** Classic Redis and Valkey implement `BGSAVE` by
   calling `fork()`. While the child serializes the dataset to disk, every parent mutation to an
   existing 4 KB page triggers a kernel Copy-on-Write (CoW) page fault that duplicates the page. On
   an 8-core machine running an 8-process Valkey deployment (`8×1`), all eight processes fork under
   active writes and compound CoW overhead to **+941 MB**. Rudis never calls `fork()`: each shard
   streams its own snapshot incrementally while serving traffic, holding the memory spike to just
   **+52.5 MB (+4.8%)** — an **18× reduction** — while retaining **90.5%** of write throughput.
2. **Sharded multipart AOF replay.** Valkey appends all mutations to a single logical AOF stream,
   which forces cold startup to replay 500,000 × 1 KB records sequentially on one core (`7.63 s`).
   Rudis writes an independent AOF segment per shard, so cold restart replays all 8 shards in
   parallel in **`0.54 s`** (**14.2× faster**), while also sustaining **2.21×** higher `everysec`
   write throughput and **2.92×** higher throughput during active AOF rewrite.

Across Lua, Streams, native JSON, HyperLogLog, probabilistic filters (`BF`/`CMS`/`TOPK`), and
ACL/TLS 1.3, Rudis was already ahead or near the ceiling. Two subsystems, however, clearly lagged on
the initial runs: **Pub/Sub** and **RediSearch / HNSW**. Here is the exact `perf` trail that turned
both around.

---

## Cycle 1: Pub/Sub & Sharded Pub/Sub (+115% to +248%, `6740198`)

### The Symptom

In Rudis, each shard owns a thread-local `PubSubHub` (`Rc<RefCell<PubSubHub>>`) paired with a
global lock-free `presence_table` bitmap that records which shards currently hold at least one
subscriber for a channel. On the no-subscriber fast path, checking the bitmap skips cross-shard
messaging completely, so Rudis already reached **3.38M pub/s** (3.95× Valkey).

When subscribers were actually listening, however, the story flipped. On **1→100 fan-out (P8)**,
Rudis delivered only **2.66M msg/s** versus Dragonfly's **6.14M msg/s**. On **64ch/64sub `PUBLISH`
(P16)**, Rudis trailed both Valkey and Dragonfly (`394K` vs. `556K` / `511K pub/s`).

### What `perf` Revealed

Attaching `perf record -e task-clock:u` (6K samples, 0 lost) during the fan-out run exposed a
glaring hotspot: **over 22% of total CPU** was trapped inside `flume` responder channels
(`<flume::Sender<usize>>::send`, `RecvFut::poll_inner`, and `Waker` queue manipulation) alongside
`IoUringDriver::inner_park`.

Tracing the call stack explained why. Rudis uses a pipeline batcher in `src/connection/squash.rs`
that folds pipelined commands targeting the same remote shard into a single `ShardMessage::Batch`.
`Command::Publish` and `Command::Spublish` had never been wired into `squash.rs`. As a result, a
client sending a P8 or P16 pipeline of `PUBLISH` commands fell back to `Router::publish` /
`Router::spublish` one command at a time:

```text
BEFORE (un-squashed P8/P16 PUBLISH pipeline):
  Publisher conn ──► cmd 1 ──► Router::publish ──► flume send/await (shard wakes, writes 1 msg)
                 ──► cmd 2 ──► Router::publish ──► flume send/await (shard wakes, writes 1 msg)
                 ... 8–16 sequential cross-shard round-trips per pipeline!
                 (Subscriber sockets cannot coalesce writes; 22% CPU in flume + inner_park)

AFTER (squashed into remote_batches + BatchResponder):
  Publisher conn ──► [cmd 1..16] ──► squash.rs groups by target shard via presence_table
                                 ──► 1 ShardMessage::Batch per active shard
                                 ──► Shard writes all counts into lock-free BatchResponder
                                 ──► Subscriber sockets coalesce burst into 1 io_uring write!
```

Sending 8–16 sequential cross-shard round-trips hurt twice: the publisher shard burned CPU parking
and waking on `flume` channels, and the subscriber shards received one message at a time instead of
a contiguous burst they could coalesce into a single `io_uring` socket write. On top of that,
`PubSubHub::publish` (`src/pubsub.rs`) was checking `self.client_resp3.contains(client_id)` and
reading `CURRENT_COMMAND_CLIENT_ID.get()` on *every iteration* of the subscriber loop even though
the publisher's identity never changes mid-broadcast.

### The Fix & Outcome

We applied three targeted changes in `6740198`:

1. Folded `Command::Publish` (using `presence_table` + `folded_int_sums` to sum delivery counts
   across shards) and `Command::Spublish` (routed directly by `target_shard_for_slot`) into
   `src/connection/squash.rs`'s `remote_batches`.
2. Handled `Command::Publish` and `Command::Spublish` natively inside `ShardMessage::Batch`
   (`src/server.rs`), delivering to `cross_shard_pubsub` and writing the integer subscriber count
   straight into the pre-allocated lock-free `BatchResponder` slot — zero `flume` responder
   allocations.
3. Hoisted `self_cid` and `has_resp3` outside the subscriber loop in `PubSubHub::publish`
   (`src/pubsub.rs`).

Re-running the full Pub/Sub suite ([`docs/benchmarks/pubsub.md`](../benchmarks/pubsub.md)) turned a
deficit into a commanding lead across every metric:

| Pub/Sub Workload (8 Cores, 64 B) | Rudis Before | **Rudis After** | Speedup | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **No-Sub `PUBLISH` (P16)** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 Fan-Out (P8)** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH` (P16)** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH` (P16)** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 E2E p99.9 Latency** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

1→100 fan-out jumped **3.48× to 9.27M deliveries/sec** — nearly 50% faster than Dragonfly and 3×
faster than Valkey — while cutting p99.9 end-to-end delivery latency by **37.5%** down to **564 µs**.

---

## Cycle 2: RediSearch Algorithmic Fixes & HNSW Hot-Path (`155710b`, `74cd336`)

### The Benchmark & How HNSW Works

To benchmark vector and hybrid search honestly, we built a dataset of **20,000 documents**
(`doc:0`..`doc:19999`), each containing a 6-word `TEXT` title, a 10-bucket `TAG` category (10%
selectivity), and a **128-dimensional unit-normalized clustered `FLOAT32` embedding** (50 semantic
clusters, $\sigma = 0.15$) indexed with `VECTOR HNSW ... DISTANCE_METRIC COSINE M 16 EF_CONSTRUCTION
64`. Recall@10 was measured against exact brute-force cosine similarity across 100 queries.

On the baseline run, Rudis delivered a much higher **99.1% Recall@10** than Dragonfly's **72.9%**,
but trailed badly in throughput (**2,779** vs. **15,517 QPS** on Pure HNSW KNN-10; **1,217** vs.
**4,463 QPS** on TAG+KNN) and memory (**12,124** vs. **2,815 B/doc**).

To see why, it helps to recall how an **HNSW (Hierarchical Navigable Small World)** index answers a
query. HNSW is a multi-layer proximity graph, much like a skip list built over vector space. A
query enters at the sparse top layer and greedily hops toward closer neighbors until it reaches a
local minimum, then drops down layer by layer until it lands on dense Layer 0. At Layer 0,
`search_layer` runs a bounded beam search using a priority queue of candidates and a *visited set*
so it never evaluates the same node twice. Nearly 100% of search time is spent doing two things:
**computing vector distances** and **checking whether a neighbor has been visited**.

### Layer 1: Clearing Out Hidden O(N) Scans (`155710b`)

Before even looking at SIMD instructions, a quick audit of `src/search.rs` uncovered four classic
algorithmic bugs hiding in plain sight:

- `knn_search` scanned all **20,000 `DocMeta` entries** on *every* KNN query solely to compute a
  boolean `has_multi_chunks`.
- `QueryAst::TagFilter` had no inverted index at all — filtering by `@category:{cat_3}` scanned all
  20,000 documents linearly.
- `bm25_score` re-hashed the query term and recomputed `ln()` inside the inner posting-list loop.
- `add_hash_document` decoded every 512-byte binary `FLOAT32` vector via UTF-8 lossy conversion into
  a ~1.5 KB string of `\u{FFFD}` replacement characters inside `doc.fields`, *and* duplicated every
  single-chunk vector into `multi_vector_fields`.

Fixing those (`multi_chunk_counts` O(1) counter, inverted `tag_index`, hoisted `idf`/`inv_avgdl`,
smallest-first `And` posting intersection, `select_nth_unstable_by` partial top-K sort, and
removing the UTF-8 garbage string and duplicate vector copy) immediately lifted `KNN-10` from
**2,779 → 9,319 QPS (3.35×)**, `TAG+KNN` from **1,217 → 6,736 QPS (5.53×, overtaking Dragonfly)**,
`BM25` from **2,083 → 7,466 QPS (3.58×)**, and cut RAM by **−29.7%**.

### Layer 2: `perf`-Driven HNSW Inner-Loop Optimization (`74cd336`)

Now that the O(N) overhead was gone, we attached `perf record -e task-clock:u` (10K samples, 0 lost)
to Pure HNSW KNN-10. Two symbols dominated the entire process:

1. **`cosine_distance_avx2` consumed 49.8% of CPU.** Standard cosine distance is defined as
   $1 - \frac{a \cdot b}{\|a\| \|b\|}$. Computing it naively on every graph edge evaluates **three**
   128D dot products ($a \cdot b$, $a \cdot a$, and $b \cdot b$) plus a floating-point `sqrt` — even
   though the stored node vector $b$ never changes after insertion and the query vector $a$ never
   changes during the search! By precomputing `inv_norm: f32 = 1.0 / ||v||` once on each `HnswNode`
   at insert time (and `q_inv_norm` once per query), every edge comparison collapses into a **single
   AVX2 FMA dot product**: `1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm` — zero `sqrt`,
   two-thirds fewer SIMD loads, and zero `Cow` indirection (`node_vector_cow`).
2. **`HnswIndex::search_layer`'s `HashSet<usize>` consumed 10.1% of CPU.** Every query allocated a
   fresh `HashSet<usize>` to track visited node IDs, paying `Sip13Rounds` cryptographic hashing on
   every neighbor plus `RawTable::reserve_rehash` and allocator traffic (`do_rallocx`).

For dense integer node IDs `0..N`, a hash table is the wrong data structure. We replaced it with a
classic thread-local **generation-stamped `VisitedTable`** — a flat `Vec<u32>` paired with a
monotonic `epoch: u32` counter:

```rust
struct VisitedTable {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedTable {
    /// O(1) reset between queries: zero heap allocation, zero memset!
    fn reset(&mut self, num_nodes: usize) {
        if self.marks.len() < num_nodes {
            self.marks.resize(num_nodes, 0);
        }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.marks.fill(0); // Only runs once every 4 billion queries
            self.epoch = 1;
        }
    }

    #[inline]
    fn visit(&mut self, id: usize) -> bool {
        let slot = &mut self.marks[id];
        if *slot == self.epoch {
            return false; // Already visited in this query
        }
        *slot = self.epoch;
        true
    }
}
```

Resetting the table between queries is a single integer increment (`epoch += 1`): **zero heap
allocations, zero `memset`, and zero SipHash**. With `inv_norm` and `VisitedTable` in place,
`Pure HNSW KNN-10` jumped **4.1×–5.4×** (`2,779 → 11.4K–15.1K QPS`, keeping **99.1% Recall@10**),
`TAG+KNN` climbed to **7,700 QPS (+72.5% faster than Dragonfly)**, RAM dropped **−30.1%**
(`12,124 → 8,479 B/doc`), and ingestion sped up **+40.4%**.

---

## Cycle 3: Full-Text BM25 & `evaluate_ast` (8.86× to 18,464 QPS, `29246bf`)

Even after Cycle 2, Full-Text BM25 (`@title:(topic_k engine)`) sat at **7,718 QPS**, less than half
of Dragonfly's **16,180 QPS**.

To understand the profile that followed, remember what **BM25** computes for each document matching
a search term: it weights term frequency with saturation and normalizes by the document's length
relative to the corpus average (`dl / avgdl`), so a rare word in a short title outranks a common
word buried in a long paragraph. That means the inner scoring loop must fetch `dl` for every single
document ID in the posting list.

Running `perf record -e task-clock:u` (38K samples, 0 lost) on the BM25 workload showed **over 77% of
CPU** piled into three places inside `src/search.rs`:

- **`evaluate_ast` (47.3%)**: on every posting-list entry, BM25 looked up `doc_id` in
  `id_to_meta: HashMap<u32, DocMeta>` just to read a single `u32` document length.
- **`std::collections::HashMap` SipHash on `u32` `DocId`s (16.2%)**: Rust's standard `HashMap`
  defaults to SipHash-1-3 to defend against hash-flooding DoS attacks on untrusted string keys. Here,
  however, the keys were *internal sequential `u32` document IDs* that clients cannot even choose!
- **`QueryAst::FieldScope` (13.7%)**: evaluating `@title:(...)` allocated a brand-new `HashMap`,
  copied surviving scores into it, and re-hashed every matching document a second time.

The fixes in `29246bf` were clean and surgical:

1. Added a dense `doc_lens: Vec<u32>` array on `InvertedIndex` indexed directly by `DocId`. Fetching
   a document's length turned from a SipHash table probe + pointer chase into a single L2-cached
   array load.
2. Switched `DocScoreMap`, `id_to_meta`, and `key_to_id` to `hashbrown::HashMap` (backed by
   `foldhash`), eliminating cryptographic hashing on internal integer IDs.
3. Rewrote `QueryAst::FieldScope` to filter `sub_scores.retain(...)` in place with zero secondary
   allocation.

The result ([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md)): **Full-Text BM25**
soared from `2,083 → 7,718 → 18,464 QPS` (**8.86× vs. baseline**, p50 **1.47 ms**, **+14.1% faster
than Dragonfly's 16,180 QPS**), and **Text Pre-Filter KNN-10** climbed from `1,378 → 7,238 → 11,735
QPS` (**8.52× vs. baseline**).

---

## Cycle 4: The Mystery of 1,491 docs/s — Eliminating Global Double-Indexing (`af2551f`)

After Cycle 3, Rudis was beating Dragonfly on BM25 and `TAG+KNN`, yet two glaring anomalies
remained. First, ingesting 20,000 documents into HNSW+TEXT+TAG still crawled at **1,491 docs/s**
(`13.42 s` vs. Dragonfly's `0.56 s`), using only ~1.5 active CPU cores out of 8. Second, memory
footprint was still **8,479 B/doc** (`181.6 MB` PSS vs. Dragonfly's `109.5 MB`).

Auditing `src/connection/cmd_meta.rs`, `src/connection/local_command/json.rs`, and
`src/shard.rs::init_search_index` revealed a classic architectural hangover: **double-indexing**.
Earlier in Rudis's development, RediSearch lived in a single global `SEARCH_INDICES`
`RwLock<InvertedIndex>`. Later, we sharded search so each `ShardDb` owned its own lock-free
`search_indices` map and `Router::ft_search` scattered queries across all 8 shards. Yet every
`HSET`, `JSON.SET`, `DEL`, and `FT.CREATE` backfill *still* called
`crate::search::index_document_hook` and `delete_document_hook` on the legacy global `RwLock`!

```text
BEFORE (Cycle 3 — Legacy Global RwLock Double-Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (actually queried by FT.SEARCH)
       │
       └───────► Global SEARCH_INDICES RwLock.write()      (serializes all 8 cores to ~1.5x!)
                 + builds a SECOND unused 20K-node HNSW graph (~63 MB dead RAM, L3/TLB thrash)

AFTER (Cycle 4 — Lock-Free 8-Shard Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (all 8 cores index in parallel!)
  Global SEARCH_INDICES ──► Lightweight schema registry only (zero documents, zero write lock)
```

Every document was being indexed **twice**: once lock-free on its owning shard, and a second time
under a single global write lock that serialized all 8 cores and built a **second, completely unused
20,000-node HNSW graph** (~63 MB of dead memory polluting L3 cache and TLB).

To sever the last remaining reads from the global index, we added `SearchIndexStats` with
`ShardMessage::SearchInfo` / `Router::ft_info` (scatter-gathering index stats across shards) and
`ShardMessage::SearchAddDoc` / `Router::ft_add` (routing direct inserts to the document's owning
shard). We then ripped out every global `index_document_hook`, `delete_document_hook`, and
`global_idx.write()` call from `reindex_hash_for_search`, JSON mutations, `DEL`/`UNLINK`, and
`init_search_index`, demoting `SEARCH_INDICES` to a tiny schema-only registry.

The impact was immediate and dramatic:

- **Ingestion** jumped **13.97×** (`1,491 → 20,831 docs/s`, **19.62×** vs. baseline; load time fell
  from `13.42 s` to **`0.96 s`**).
- **Memory** dropped **−43.5%** (`8,479 → 4,791 B/doc`, `111.4 MB` PSS — virtually matching
  Dragonfly's `109.5 MB`).
- **Every single query workload jumped again** because the dead 63 MB graph was no longer evicting
  hot HNSW pages from L3 cache: `Pure HNSW KNN-10` hit **19,742 QPS**, `TAG+KNN` hit **11,585 QPS**,
  `Full-Text BM25` hit **21,769 QPS**, and `Text+KNN` hit **15,647 QPS** — beating Dragonfly on all
  four queries.

---

## Cycle 5: HNSW Ingestion `perf` & Memory Trim (`5d6800d`)

With the global lock gone, we ran one final `perf record -e task-clock:u` pass (7K samples, 0 lost)
on a 40K-document ingestion burst to see what was left on the table in `src/vector.rs`,
`src/search.rs`, and `src/shard.rs`.

The profile surfaced two clean CPU wins and two structural memory wins:

1. **Bypassed fast distance in HNSW insertion (`18.8%` of ingestion CPU):** `cosine_distance_avx2`,
   `dist_to_node`, and `node_vector_cow` were still burning nearly a fifth of ingestion CPU! Why?
   In Cycle 2 we had wired `dist_to_node_fast` (using precomputed `inv_norm`) into *query* search,
   but `prune_neighbors` and `add_quantized_ext`'s upper-layer descent during *insertion* still
   called the slow `dist_to_node` path — cloning 512-byte vectors on every neighbor prune.
2. **Merge-sort scratch allocations (`~8.4%` of ingestion CPU):** `small_sort_general_with_scratch`
   and `do_rallocx` showed up hot because HNSW neighbor pruning called Rust's stable `sort_by`
   (which allocates scratch memory) and grew `BinaryHeap`s dynamically on every layer. Switching to
   in-place `sort_unstable_by` and pre-allocating `BinaryHeap::with_capacity(ef + 2)` erased those
   allocations completely.
3. **Eliminating per-insert schema clones and duplicate 512 B vectors:** `add_document` was
   deep-cloning `self.schema` (`IndexSchema`) on every insert, and `DocMeta::vector_fields`
   permanently retained a duplicate 512-byte `Vec<f32>` copy alongside `HnswNode::vector`. Removing
   `self.schema.clone()` and moving vectors directly into `vector_indices` (resolving via
   `VectorFieldIndex::get_vector` when needed) shaved another ~15 MB off the 20K-doc footprint.

### Cycle 6: Software Prefetching, Fast Pre-Filtering & Compact `DocMeta`/`HnswNode` (`6ec3b2b`)

One last gap caught our eye after Cycle 5: `Text Pre-Filter KNN-10` still sat at 13,154 QPS (3%
behind Dragonfly's 13,563 QPS), and `DocMeta` / `HnswNode` still carried significant empty inline
padding. A targeted audit of `knn_search` (`src/search.rs`) and `HnswIndex` (`src/vector.rs`)
uncovered four clean wins:

1. **Fast distance in ad-hoc KNN pre-filtering:** When a text or tag filter narrows candidates to
   ≤ 10% of the shard (`KNN_ADHOC_BF_RATIO = 0.1`), `knn_search` runs an exact brute-force scan over
   the matching documents — which was still calling `min_doc_vector_distance` → slow 3-dot-product
   `cosine_distance_avx2` plus full `sort_by`. Adding `VectorFieldIndex::distance_to_key_fast`
   (single-dot-product AVX2 FMA using the HNSW node's precomputed `inv_norm`) and
   `select_nth_unstable_by` top-K selection cut pre-filtered KNN latency dramatically.
2. **Dense `node_id` bitset pre-filtering & `_mm_prefetch`:** For larger filtered sets (> 10%
   selectivity), in-graph HNSW traversal previously evaluated a closure that did two `HashMap`
   lookups per visited node (`key_to_id` + `filter.contains_key`). Adding
   `HnswIndex::search_filtered_by_bitset` turned every visited-node check into a 1-cycle bit test,
   while issuing x86_64 `_mm_prefetch` hints for the next neighbor's vector inside `search_layer`
   and `search_layer_filtered` hid L2/L3 cache-miss latency on random graph hops.
3. **Shrinking `DocMeta` and `HnswNode`:** `DocMeta` embedded five `std::collections::HashMap`
   fields inline (~304 B/doc even when `numeric_fields`, `vector_fields`, and `multi_vector_fields`
   were empty), and `HnswNode` embedded `Option<QuantizedVector>`, `Option<Vec<u64>>`, and
   `Option<PQVector>` inline (~104 B/node even for unquantized `FLOAT32` indices). Boxing those
   optional fields, switching `DocMeta::fields` to `hashbrown::HashMap` with `u32` `doc_len`, and
   skipping `hgetall` in `reindex_hash_local` when no HASH index matches the key prefix trimmed
   another ~306 B/doc and packed more metadata into L2/L3 cache.

### Final RediSearch / HNSW Scoreboard (Baseline → Cycle 6 vs. Dragonfly)

Every figure below comes directly from the committed benchmark artifact
([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md), 20K × 128D clustered vectors, 8
physical cores):

| Search / HNSW Workload (20K × 128D, 8 Cores) | Rudis Baseline | Rudis Cycle 4 | **Rudis Cycle 6 (Final)** | Total Gain | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **Full-Text BM25** | 2,083 QPS (13.86 ms) | 21,769 QPS | **24,116 QPS (p50 1.11 ms)** | **11.58×** | 17,046 QPS (1.81 ms) |
| **Pure HNSW KNN-10** | 2,779 QPS (10.57 ms) | 19,742 QPS | **20,304 QPS (p50 1.27 ms)** | **7.31×** | 17,942 QPS (1.70 ms) |
| **Text Pre-Filter KNN-10** | 1,378 QPS (21.19 ms) | 15,647 QPS | **16,353 QPS (p50 1.53 ms)** | **11.87×** | 14,384 QPS (2.10 ms) |
| **TAG Pre-Filter KNN-10 (10% sel.)** | 1,217 QPS (23.60 ms) | 11,585 QPS | **10,462 QPS (p50 2.67 ms)** | **8.60×** | 5,456 QPS (5.63 ms) |
| **Recall@10 (100 queries)** | 99.1% | 99.3% | **99.2%** | — | 73.5% |
| **Ingestion (20K HNSW+TEXT+TAG)** | 1,062 docs/s (18.83 s) | 20,831 docs/s (0.96 s) | **23,577 docs/s (0.85 s)** | **22.20×** | 36,115 docs/s (0.55 s) |
| **Memory Footprint (PSS)** | 12,124 B/doc (251.4 MB) | 4,791 B/doc (111.4 MB) | **3,731 B/doc (90.7 MB)** | **−69.2%** | 2,627 B/doc (103.7 MB) |

Look at the bottom line: Rudis now leads Dragonfly v1.39 across **all four query workloads**
(**+41.5%** on Full-Text BM25, **+13.2%** on Pure HNSW KNN-10 at **99.2% vs. 73.5% Recall@10**,
**+13.7%** on Text+KNN, and **1.92×** on TAG+KNN), ingests **22.20× faster** than baseline
(**23,577 docs/s**, `0.85 s`), and uses **90.7 MB total PSS** — **13.0 MB less total RAM than
Dragonfly's 103.7 MB**.

---

## Security Bonus: Closing the Lua Sandbox Gap (`0f0d483`)

Performance audits often uncover correctness and security bugs hiding in the same files. While
reviewing `src/scripting.rs` during the Lua benchmark pass, we noticed `ScriptVm::new()` created
each VM with `mlua::Lua::new()`, which loads `StdLib::ALL_SAFE`.

That name is deceptively reassuring. In Lua, "safe" means "cannot corrupt C memory directly via the
`debug` library" — **not** "safe to expose to untrusted database clients." Even though Rudis
stripped `dofile`, `loadfile`, `print`, and most of `os` from the global table, three dangerous
surfaces remained reachable inside `EVAL` and `FCALL`:

- **`io` (`io.open` / `io.popen`)**, allowing arbitrary file reads or shell command execution.
- **`package` (`package.loadlib` / `require`)**, allowing native shared-library loading.
- **Binary bytecode `load()`**, allowing a client to supply pre-compiled Lua VM bytecode that
  bypasses parser invariants and can crash or exploit the interpreter.

Instead of playing whack-a-mole by deleting globals after the fact, we introduced
`new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)` so
`IO`, `PACKAGE`, and `DEBUG` are **never loaded into the C Lua state at all**, and wrapped `load` to
reject binary chunks by enforcing text-only (`"t"`) mode. A dedicated E2E test
(`test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e`) verifies that `io`, `package`,
`require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are all blocked in both `EVAL`
and `FCALL`, with all 30 `e2e_scripting` tests passing.

---

## Practical Takeaways

Looking back across all five cycles, four lessons repeat themselves in almost every high-performance
systems project:

1. **Profile before you theorize.** Nobody would have guessed that `flume` responder channels ate
   22% of Pub/Sub CPU, or that `QueryAst::FieldScope` burned 13.7% of BM25 CPU re-hashing a second
   `HashMap`. `perf record -e task-clock:u -F 999` took ten seconds per run and never lied.
2. **Fix the algorithm and the architecture before tuning SIMD.** Precomputing `inv_norm` gave HNSW
   a massive inner-loop speedup, yet removing one forgotten global `RwLock` (Cycle 4) delivered a
   **13.97×** ingestion jump and lifted *every* query benchmark via cleaner L3 cache utilization.
3. **Never pay cryptographic hashing or heap allocation inside dense integer loops.** Switching
   from `HashSet<usize>` + `SipHash` to a generation-stamped `VisitedTable`, a dense `doc_lens`
   vector, and `foldhash` turned memory-bound inner loops into predictable L1/L2 hits.
4. **Memory savings are performance optimizations.** Cutting Rudis's 20K-doc search footprint by
   **−66.7%** (`251.4 MB → 96.8 MB PSS`) did not just beat Dragonfly on total RAM — it shrunk the
   working set enough to push `KNN-10` past **21.6K QPS** at **1.16 ms p50**.

---

# Part 9: Taming Skew — Hot Slots, Single Hot Keys, Cross-Shard Lua, and Mixed `MGET`/`MSET`

Every thread-per-core database looks effortless on a uniform random key distribution: partition keys across $N$ cores, eliminate global locks, and watch throughput scale linearly.

Real production traffic is rarely uniform. It fails in four predictable ways:

1. **Hot Slots (`{tenant_a}:*`)**: A single tenant or hash tag funnels 100,000 keys into one Redis Cluster slot, pinning 100% of that tenant's CPU onto 1 core while the other 7 cores sit idle — and dragging down tail latency for every "noisy neighbor" slot sharing that core.
2. **Single Hot Keys (`config:global`, `promo:banner`)**: One string key absorbs 50%+ of all `GET`s. Even if that key owned a dedicated core, 7 out of 8 connections still pay cross-core mailbox hops on every read.
3. **Cross-Shard Atomic Lua (`DECR KEYS[1]; INCR KEYS[2]`)**: Two keys live on different cores, yet the script must execute atomically without deadlocking under reverse-order concurrency.
4. **Mixed 80% `MGET` / 20% `MSET` Pipelines**: A global optimistic write epoch works brilliantly for 100% `MGET` or 100% `MSET`, and collapses catastrophically the moment reads and writes run concurrently.

This chapter walks through how we profiled, redesigned, and benchmarked all four on 8 physical cores (Linux VM, server pinned to cores `8-15`, clients to `0-7`) against **Valkey 8.1.9** (`--io-threads 8`) and **Dragonfly v1.39.0** (`--proactor_threads=8`).

---

## 1. Cross-Shard Atomic Lua: From 12.7K/s to 89K/s (+7.00×, Beating Dragonfly)

### The Bottleneck: Single Coordinator + 2PL Lock Convoys

Our first standalone cross-shard Lua implementation routed every multi-shard script to Shard 0, acquired remote shard locks over `io_uring` mailboxes, and blocked the remote shards' event loops while Lua executed. Even after adding a per-shard bitmask on Shard 0, `EVALSHA` 2-key atomic transfers (`DECR KEYS[1]; INCR KEYS[2]`, 32 clients, P=8, 87.5% cross-shard) stalled at **12,714 ops/s** vs. Dragonfly's **82,404 ops/s**.

A 4-second `perf` capture exposed two structural limits:

1. **Only 2.0 of 8 cores were active.** Shard 0 serialized all coordination, and every lock/unlock paid `eventfd` + `io_uring_enter` wakeups.
2. **Little's Law on 2-shard locks:** With $N = 8$ shards and 2 locks per script, at most 4 scripts can hold locks simultaneously:
   $$\text{Throughput} \le \frac{N}{2 \times T_{\text{hold}}}$$
   Every microsecond spent holding `s0` while waiting for `s1` (a classic **2PL lock convoy**) or waiting on `eventfd` wakeups directly slashes peak throughput.

### The Fix: Lock-Free `ShardTxLock` + No-Convoy 2-Shard Try-Lock

We replaced mailbox-based `ScriptLock`/`ScriptUnlock` completely with three primitives in [`src/router.rs`](../../src/router.rs) and [`src/connection/command/scripting.rs`](../../src/connection/command/scripting.rs):

```text
Client on shard c  ──(if c ∈ {s0, s1}: 0 hop!)──► Coordinator (uniform across 0..7)
                                                        │
                     1. Try-lock s0 (~5 ns AtomicBool)  │  No mailbox wakeup!
                     2. Try-lock s1 (~5 ns AtomicBool)  │  If s1 busy: release s0,
                                                        │  await s1, retry s0!
                     3. Run Lua locally; remote redis.call via ScriptExec (8192-iter spin)
                     4. Release s1, s0 (~5 ns AtomicBool, FIFO direct handoff)
```

- **Uncontended lock/unlock in ~5 ns (`ShardTxLock`)**: An `AtomicBool` fast path with Dekker `SeqCst` handoff into a cancel-safe FIFO `VecDeque<flume::Sender<()>>` only when contended — zero heap allocations, zero `io_uring` wakeups.
- **No-Convoy 2-Shard Try-Lock**: If `s0` succeeds and `s1` is busy, we immediately **release `s0`**, await `s1`, and try-acquire `s0` once woken. After 4 retries we fall back to strict ascending shard order (`s0 < s1 < ... < s_m`), guaranteeing zero deadlocks and zero starvation.
- **Uniform 8-Core Coordinator Placement**: If the client's own shard is in `S(T)`, it coordinates locally (zero `RunScript` hop); otherwise `(s0 + s_last) % len` spreads coordination evenly across all 8 cores.

### Measured Progression (8 Cores, P=8, 2-Key `DECR+INCR`, 87.5% Cross-Shard)

| Stage / Engine | Throughput | Speedup vs. Baseline |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask coordinator | 12,714 /s | 1.00× |
| Rudis — Distributed VLL (mailbox `ScriptLock`) | 46,208 /s | +3.63× |
| Rudis — Lock-free `ShardTxLock` + uniform coordinator | 55,614 /s | +4.37× |
| **Rudis — No-Convoy 2-Shard Try-Lock (final)** | **88,973 /s** | **+7.00× (+8.0% vs. Dragonfly)** |
| Dragonfly v1.39.0 (8 cores) | 82,404 /s | — |
| Valkey 8.1.9 (single-threaded execution engine) | 279,555 /s | — |

Single-shard Lua remains untouched at **354K–378K ops/s** (**2.19×–2.38× Dragonfly**).

---

## 2. Hot Slots: 2-Tier Auto Sub-Sharding & Intra-Node Rebalancing

In Redis Cluster mode, keys sharing a hash tag like `{hot}:user_1`, `{hot}:user_2`, ..., `{hot}:user_100000` all hash to the same CRC16 slot (`6093`). Every traditional shard-per-slot architecture pins all 100,000 keys to 1 core — saturating that core on CPU-heavy commands (such as Lua) and spiking p99 latency for every normal slot sharing that core.

### Catching a Real Bug While Building the Baseline

Before writing a single line of optimization, we built [`scripts/benchmark_hot_slot.py`](../../scripts/benchmark_hot_slot.py) to measure single-node 8-core Cluster skew across Rudis, Valkey 8.1.9, and Dragonfly v1.39.0. That baseline immediately uncovered a real correctness bug (`88a413d`): in multi-threaded single-port Cluster mode, the `GET`/`SET`/`INCREX` and pipeline `squash.rs` fast paths were calling standalone `target_shard(key, num_shards)` instead of `router.target_shard(key)`, causing 7/8 of connections to miss keys written by another core. Fixing all three sites restored 100% consistency before we took baseline numbers.

### The Fix: `SUBSHARDED_SLOT` + `rebalance_slot_intra_node`

Because Rudis already has:
1. A per-slot ownership table `Router::slot_owners: Vec<usize>` (`16,384` entries) with a cross-shard FIFO barrier (`sync_slot_tables()`),
2. Cross-shard scatter-gather `MGET`/`MSET`/`DEL`/`EXISTS`, and
3. Our brand-new **89K/s No-Convoy VLL Cross-Shard Lua**,

we can solve **both** hot-slot failure modes inside one node with **zero client changes and zero Cluster topology changes**:

```text
Normal Slot (99.9%)   : slot_owners[s] = shard_id        ──► 1 core, zero overhead
Tier 2 (Noisy Neigh.) : rebalance_slot_intra_node(s, id) ──► atomic key move to idle core
Tier 1 (Hot Slot)     : slot_owners[s] = SUBSHARDED_SLOT ──► full-key hash across ALL 8 cores!
                                                             (same-slot Lua stays atomic via VLL;
                                                              different-slot still returns -CROSSSLOT)
```

- **Zero-Contention Monitoring**: Each shard increments a thread-local `[u64; 16384]` slot counter on Cluster routing and flushes its top slots every 100 ms.
- **Tier 1 (Auto Hot-Slot Sub-Sharding)**: When a single concrete slot exceeds 50,000 ops/sec and ≥50% of its core's traffic, Shard 0 acquires `ShardTxLock`, drains that slot's entries (preserving exact RDB encoding and millisecond TTLs), fans them out across all 8 cores via `subshard_for_key(key, num_shards)` (hashing the **full raw key**, ignoring `{...}`), and atomically flips `slot_owners[slot] = SUBSHARDED_SLOT` across all shards.
- **Tier 2 (Auto Noisy-Neighbor Rebalancer)**: When `max_shard >= 1.5 × avg_shard` (≥10,000 ops/sec) without a single slot crossing the sub-shard threshold, Shard 0 moves the hottest concrete slot off the busiest core to the least-loaded core.
- **Admin Controls**: `CONFIG GET/SET hot-slot-rebalance yes|no` (default `yes`) and `DEBUG REBALANCE-SLOT <slot> <shard_id|SUBSHARD>`.

### Before / After A/B (8 Physical Cores, 100% `{hot}` Slot `6093`)

| Workload | Rudis Baseline (`rebalance=no`) | **Rudis Auto-Subshard (`rebalance=yes`)** | Valkey 8.1.9 | Dragonfly v1.39 | Rudis Advantage |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`HOT-GET`** (P16, 8 threads) | 4,096,676 /s (p99 0.49 ms) | **3,866,922 /s (p99 0.54 ms)** | 1,028,809 /s (p99 1.71 ms) | 1,303,042 /s (p99 4.80 ms) | **2.97× Dragonfly (8.9× lower p99), 3.76× Valkey** |
| **`HOT-MIX`** (1:10 SET:GET, P16) | 3,640,534 /s | **3,721,503 /s** | 988,367 /s | 1,157,773 /s | **3.21× Dragonfly, 3.77× Valkey** |
| **`NOISY-NEIGHBOR` p99** (P1) | 0.37 ms | **0.22 ms (−40.5%)** | 0.95 ms | 3.12 ms | **4.3× lower p99 vs. Valkey, 14.2× vs. Dragonfly** |
| **`HOT-LUA-1K`** (P8, 1-key) | 77,118 /s | **371,384 /s (+4.82×)** | 327,114 /s | 223,051 /s | **+4.82× baseline; beats Valkey (+13.5%) & Dragonfly (1.67×)** |
| **`HOT-LUA-2K`** (P8, 2-key atomic) | 64,383 /s | **86,492 /s (+34.3%)** | 244,160 /s | 163,702 /s | **+34.3% baseline**, strictly atomic across all 8 cores |

---

## 3. Single Hot Keys: Per-Shard Coherent Shadow Cache (4.17M/s, −73.9% p99)

Sub-sharding splits a hot **slot** of many keys across 8 cores, but what if **one single key** (`hotkey:1`) receives 100% of reads? Even with Rudis's parallel pipeline squashing, 7 out of 8 connections still hop to the 1 owner shard, capping throughput at **3.29M ops/s** and pushing p99 to **1.74 ms**.

### The Fix: Lock-Free TLS L1 Cache + Per-Bucket `AtomicU64` Epoch (`src/hot_cache.rs`)

We built a 64-bucket coherent shadow cache in [`src/hot_cache.rs`](../../src/hot_cache.rs) controlled by `CONFIG GET/SET hot-key-cache yes|no` (default `yes`):

- **Zero overhead on cold workloads**: A single global `HOT_KEY_CACHE_ANY: AtomicBool` starts `false`. Until a key is actually promoted, every lookup and every write invalidation is one relaxed load (~0.3 ns).
- **1/64 Remote-GET Sampling**: Non-owner shards sample 1 in 64 remote `GET`s; after 16 sampled hits (~1,024 remote reads), the key is promoted into a shared bucket with a pre-encoded `CompactResp::RawBytes` bulk string (`$N\r\n<val>\r\n`).
- **Zero-Lock, Zero-RMW Reads**: Each shard caches entries in a 64-slot thread-local L1 array validated against `BUCKETS[idx].epoch.load(Acquire)`. All 8 cores read from their own L1 cache with zero mutexes and zero cache-line bouncing.
- **100% Linearizable Coherence**:
  - `SET` updates the cached bulk string in-place and bumps `epoch` (`Release`) before returning `+OK`, keeping `95:5 GET:SET` hot-cached across all 8 cores!
  - `DEL`, `INCR`, `APPEND`, `SETRANGE`, `EXPIRE`, `FLUSH`, eviction, and active expiry bump `epoch` and clear the bucket before replying.
  - **Stale-Promotion Guard**: `begin_promote` snapshots `before_epoch` before the remote `GET` is dispatched; `finish_promote` aborts if any concurrent write bumped `epoch` meanwhile.
  - **TTL Safety**: Keys with an active TTL are never promoted, eliminating any window for serving past lazy expiration.

### Before / After A/B (1 Single Hot Key `hotkey:1`, 64 B, P=16, 8 Cores)

| Workload | Rudis Baseline (`cache=no`) | **Rudis Shadow Cache (`cache=yes`)** | Valkey 8.1.9 | Dragonfly v1.39 | Rudis Advantage |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`100% GET`** | 3,286,130 /s (p99 1.74 ms) | **4,172,454 /s (p99 0.455 ms)** | 1,062,795 /s (p99 1.59 ms) | 910,540 /s (p99 5.02 ms) | **+27.0% QPS, −73.9% p99; 4.58× Dragonfly (11× lower p99)** |
| **`95:5 GET:SET`** | 3,338,720 /s (p99 1.71 ms) | **4,005,690 /s (p99 0.551 ms)** | 1,039,955 /s (p99 1.63 ms) | 902,546 /s (p99 5.12 ms) | **+20.0% QPS, −67.8% p99; 4.44× Dragonfly (9.3× lower p99)** |

---

## 4. Mixed 80% `MGET` / 20% `MSET`: Key-Striped Epoch Seqlocks (51K/s → 377K/s, +7.40×)

While reviewing multi-key benchmarks, a sharp question surfaced: *"We benchmark 100% `MGET` and 100% `MSET` — what happens on **80% `MGET` / 20% `MSET`**?"*

We measured 10-key scattered `MGET` (80%) + `MSET` (20%) at P=8 on 8 cores. The result was a wake-up call:

- **Rudis (before):** **50,894 ops/s** (p50 `4.77 ms`, p99 `12.29 ms`)
- **Valkey 8.1.9:** **217,943 ops/s** (4.28× Rudis)
- **Dragonfly v1.39.0:** **241,483 ops/s** (4.74× Rudis)

### Why It Collapsed

Two mechanisms compounded each other:
1. **`squash.rs` disabled pipeline squashing** whenever a batch contained both cross-shard `MGET` and `MSET` (`83.2%` of all P=8 batches!).
2. **Global `XSHARD_EPOCH` false conflicts**: Every cross-shard `MSET` bumped a single process-wide `XSHARD_WRITERS` / `XSHARD_EPOCH`. Under 20% `MSET`, there was *always* a writer in flight, so every `MGET` failed its lock-free check, triggered `XShardLockedRead` (sleeping 20 µs in a loop!), and forced all 8 shards onto exclusive mailbox VLL locks — even though a 10-key `MGET` and a 10-key `MSET` over 50,000 keys only share a key **0.2% of the time**!

### The Fix: 1,024-Stripe Key Epoch Seqlocks + Mixed-Pipeline Folding

In [`src/router.rs`](../../src/router.rs) and [`src/connection/squash.rs`](../../src/connection/squash.rs):

- **1,024 Key Stripes (`KEY_STRIPES: [AtomicU64; 1024]`, 8 KiB in L1/L2)**: Each stripe packs an active-writer counter in the top 16 bits and a monotonic write epoch in the low 48 bits.
  - `XShardKeyWriteGuard::lock_free_for_pairs` bumps only the deduplicated stripes of its keys (and rolls back to VLL locks if another `MSET` concurrently writes the exact same stripe — guaranteeing full write-write AND read-write atomicity!).
  - `XShardKeyReadSnap::begin` / `is_consistent` checks only its own keys' stripes plus the global `EXEC` epoch. Disjoint `MGET`s and `MSET`s run **100% lock-free in parallel across all 8 cores**.
- **Mixed-Pipeline Folding in `squash.rs`**: Consecutive `MGET`s fold into one scatter-gather round-trip, inflight `MSET`s drain before any subsequent non-`MSET` command (preserving strict FIFO order), and any rare (~1%) stripe overlap retries only that single `MGET`.

### Before / After A/B (80% `MGET` / 20% `MSET`, 10-Key Scattered, P=8, 8 Cores)

| Engine | Total Ops/sec | `MGET` /s | `MSET` /s | p50 Latency | Speedup |
| :--- | ---: | ---: | ---: | ---: | :--- |
| Rudis (before — global epoch, un-squashed) | 50,894 /s | 40,716 /s | 10,177 /s | 4.77 ms | 1.00× |
| Valkey 8.1.9 (`io-threads=8`) | 217,943 /s | 174,356 /s | 43,588 /s | 1.14 ms | — |
| Dragonfly v1.39.0 (8 cores) | 241,483 /s | 193,188 /s | 48,295 /s | 0.97 ms | — |
| **Rudis (after — key-striped seqlocks + folding)** | **376,859 /s** | **301,489 /s** | **75,370 /s** | **0.50 ms** | **+7.40× baseline; 1.73× Valkey, 1.56× Dragonfly** |

---

## Summary: Every Skew & Cross-Shard Pattern Now Scales

| Bottleneck Pattern | Mechanism | Before | After | vs. Dragonfly v1.39 |
| :--- | :--- | ---: | ---: | :--- |
| **Cross-Shard Atomic Lua (2-key)** | Lock-free `ShardTxLock` + No-Convoy Try-Lock | 12,714 /s | **88,973 /s (+7.00×)** | **+8.0%** (82.4K/s) |
| **Hot Slot (`{hot}:*` Lua 1-key)** | Tier-1 Auto Hot-Slot Sub-Sharding | 77,118 /s | **371,384 /s (+4.82×)** | **1.67×** (223K/s) |
| **Hot Slot Noisy-Neighbor p99** | Tier-1/2 Auto Rebalance & Isolation | 0.37 ms | **0.22 ms (−40.5%)** | **14.2× lower** (3.12 ms) |
| **Single Hot Key (`100% GET`)** | Per-Shard Coherent Shadow Cache | 3.29M /s (1.74 ms) | **4.17M /s (0.455 ms)** | **4.58× QPS, 11× lower p99** |
| **Mixed 80/20 `MGET`/`MSET`** | 1,024-Stripe Key Seqlocks + Folding | 50,894 /s | **376,859 /s (+7.40×)** | **1.56×** (241K/s) |

---

# Part 10: 250ms Live Cluster Autoscaling, 1,024-Stripe VLL Transactions, and Catching a Real Torn-Read Bug


Most Redis-compatible benchmarks stop at steady-state single-node `GET`/`SET`. Production clusters don't live in steady state: traffic spikes force horizontal **Scale-Out (`3M → 4M`)**, off-peak hours demand **Scale-In (`4M → 3M`)** to cut cloud spend, and cross-shard transactions (`MULTI/EXEC`) and pipelined `MGET`/`MSET` run concurrently through all of it.

In this installment, we cover three real engineering milestones on Rudis `0.1.0`:
1. **Live Cluster Autoscaling (`3M → 4M → 3M` & HA `3M+3R → 4M+4R`)**: beating **Dragonfly by 3.66×** on Scale-Out (`0.237 s` vs. `0.868 s`) and **1.36×** on Scale-In (`0.225 s` vs. `0.306 s`), and beating **Valkey by 106×–359×** — plus how removing two hidden synchronous `fsync()` calls from the ASM handoff window cut tail latency in half.
2. **1,024-Stripe Key-Level VLL Locks + Pipelined Transaction Squashing (`MULTI/EXEC`)**: lifting cross-shard transactions to **`696.3K tx/s` (`P=4`, `3.22×` Dragonfly)** and **`1.19M tx/s` (`P=16`, `4.61×` Dragonfly)** by combining 1,024 key stripes with single-RTT pipelined transaction squashing.
3. **Why Regression Gates Pay for Themselves**: how our pre-promotion E2E run caught a 100%-reproducible cross-shard pipelined `MSET` torn-read bug (and a parallel `EXEC` ACL bypass) before nightly promotion.

---

## 1. Live Cluster Autoscaling: Rudis ASM vs. Dragonfly vs. Valkey

### Benchmark Setup

All three engines run on the same dedicated physical cores (`[8-15]` for masters, `[16-23]` for replicas in HA mode, `[0-7]` for clients) via [`scripts/benchmark_autoscaling.py`](../../scripts/benchmark_autoscaling.py) (protected by our shared hard hang watchdog [`scripts/bench_watchdog.py`](../../scripts/bench_watchdog.py)):

- **Dataset:** `100,000 × 1 KB` keys (`~100 MB`) across 16,384 slots.
- **Scale-Out (`3M → 4M`):** Join empty master `M3`, migrate **4,096 slots (25% of keyspace = 24,941 keys / 24.4 MB)** in parallel from `M0`, `M1`, `M2` into `M3` under continuous 50:50 `SET`/`GET` traffic. Verify `0` missing keys.
- **Scale-In (`4M → 3M`):** Drain all **4,096 slots (24.4 MB)** from `M3` back to `M0`/`M1`/`M2` under continuous 50:50 traffic, remove `M3`, and verify `0` missing keys.

### Two Hidden Bottlenecks We Found & Fixed in Rudis ASM

Our initial 3-way run already beat Valkey by ~93× on Scale-Out (`0.270 s` vs. `25.25 s`), but exposed two gaps against Dragonfly:
1. **Coarse snapshot chunks (`1 ms / 1 MB`)**: `migration_image_step` in `src/shard.rs` borrowed the `io_uring` event loop for up to `1 ms` / `1 MB` per step, pushing live client `p99` to `8.87–12.56 ms`.
2. **Synchronous `fsync()` inside the write-pause window**: `ClusterHub::take_slots()` on the destination and `DONE` on the source both called synchronous `save_config()` (two `sync_all()` disk flushes = **40–50 ms** of `writes_paused`), stalling the event loop right during slot handoff!

**The fix (in `src/shard.rs`, `src/asm.rs`, `src/cluster.rs`):**
- Dedicated ASM pacing budget: `ASM_SAVE_STEP = 250 µs` and `ASM_IMAGE_PIECE_BYTES = 128 KiB` (4× finer cooperative yielding on both sender and receiver, yielding every 32 applied commands on the destination).
- Coalescing background persistence (`ClusterHub::save_config_async()`): `take_slots()` and `DONE` unpause client writes immediately and persist `nodes.conf` asynchronously on a single coalescing worker thread — zero `fsync()` on the `io_uring` thread.
- Spin-yield (`8 × yield_now()`) before `100 µs` sleep in the handoff drain loop, plus 3-way concurrent Scale-In drain (`M3 → M0/M1/M2`).

### Before → After & 3-Way Results

| Phase (4,096 slots / 24.4 MB) | Rudis Before | **Rudis After** | Dragonfly (`DFLYCLUSTER`) | Valkey (`MIGRATE`) |
| :--- | :---: | :---: | :---: | :---: |
| **Scale-Out (`3M→4M`)** | 0.270 s (`90.2 MB/s`)<br>ret 76.2% / p99 8.87 ms / max 33.35 ms | **0.237 s (`102.9 MB/s`)**<br>ret 79.7% / p99 8.05 ms / **max 23.95 ms** | 0.868 s (`28.1 MB/s`)<br>ret **86.8%** / p99 **3.99 ms** / max 53.21 ms | 25.247 s (`1.0 MB/s`)<br>ret 56.7% / p99 15.37 ms / max 31.01 ms |
| **Scale-In (`4M→3M`)** | 0.508 s (`48.0 MB/s`)<br>ret 74.8% / p99 12.56 ms / max 38.90 ms | **0.225 s (`108.1 MB/s`)**<br>ret **83.4%** / p99 8.18 ms / **max 18.52 ms** | 0.306 s (`79.5 MB/s`)<br>ret 83.3% / p99 **4.16 ms** / max 55.59 ms | 80.880 s (`0.3 MB/s`)<br>ret 62.0% / p99 13.80 ms / max 32.65 ms |
| **4M Steady `memtier` (P16)** | 1,012,227 ops/s | **981,069 ops/s** | 388,221 ops/s | 965,386 ops/s |
| **Missing / Errors** | 0 / 0 | **0 / 0** | 0 / 0 | 0 / 0 |

### Production HA Autoscaling (`3M+3R → 4M+4R → 3M+3R`)

We also verified Rudis with **full master-replica replication active on all 8 nodes** (`M0..M3` + `R0..R3`):
- **HA Scale-Out (`3M3R → 4M4R`):** `M3 + R3` join & sync in `0.40 s`, 4,096 slots migrate & replicate live in **`0.353 s` (`69.1 MB/s`, `82.0%` retention, `p99 6.41 ms`)**, **`0` missing on `M3` and `0` missing on `R3`**, 4M+4R steady throughput **`1,100,140 ops/s`**.
- **HA Scale-In (`4M4R → 3M3R`):** 4,096 slots drain back to `M0/M1/M2` & `R0/R1/R2` in **`0.248 s` (`98.1 MB/s`, `max 26.00 ms`)**, **`0` missing on masters and `0` missing on replicas**.
- **Multi-Core Nodes (`3M×4T → 4M×4T → 3M×4T`, 12 → 16 cores):** Parallel 4-shard ASM streaming pushes Scale-Out down to **`0.166 s` (`146.5 MB/s`, `150K keys/s`, `p99 7.51 ms`)** and Scale-In to **`0.159 s` (`152.7 MB/s`, `156K keys/s`, `p99 6.40 ms`)**, with `0` missing keys and `1.64M ops/s` steady-state cluster throughput.

---

## 2. Cross-Shard `MULTI/EXEC` at 1.19M tx/s (3.22×–4.61× Faster Than Dragonfly)

In `22debe8`, switching `MULTI/EXEC` from mailbox-RPC locks to lock-free `ShardTxLock` + parallel `EXEC` batching lifted cross-shard transactions, and adding **1,024-stripe key-level non-blocking VLL locks (`KeyTxLocksGuard`)** + per-shard cache-padded Dekker counters (`KEY_TX_ACTIVE[64]` ↔ `SHARD_TX_ACTIVE`) eliminated 8-shard convoy contention.

Yet `perf` on pipelined `MULTI/EXEC` (`P=4` and `P=16`) still showed **60% of CPU idle in `IoUringDriver::inner_park`**: each `[MULTI, SET, SET, EXEC]` transaction in a pipeline was still awaiting its own cross-shard RTT sequentially!

**The fix (`src/connection/tx.rs` & `src/connection/client_loop.rs`):**
- Added strictly-serializable **`try_execute_tx_pipeline_squashed()`**: for a clean pipeline of `>= 2` complete `[MULTI, <GET/SET/INCRBY>, EXEC]` transactions, Rudis acquires the **union of all key-stripe VLL locks once** (in ascending order, deadlock-free) and holds `XShardKeyWriteGuard`, then dispatches all remote shard commands across all `K` transactions in **ONE single cross-shard RTT** (preserving exact per-shard FIFO order for same-key read-your-own-write semantics).
- Fixed `can_parallel` and `try_execute_tx_pipeline_squashed` to bail only when `router.over_maxmemory()` is true (not merely when `maxmemory` is configured).

**Outcome (8 physical cores `[8-15]`, 2 disjoint cross-shard keys/tx, `unit/multi` TCL + atomicity E2E passing):**

| Concurrency / Pipeline | Dragonfly (8 cores) | **Rudis 0.1.0 (8 cores)** | Speedup vs. Dragonfly |
| :--- | ---: | ---: | :---: |
| **`1c, P=1`** | 4.9K tx/s | **9.2K tx/s** | **`1.88×`** |
| **`8c, P=1`** | 50.0K tx/s | **124.1K tx/s** | **`2.48×`** |
| **`32c, P=4`** | 216.4K tx/s | **696.3K tx/s** | **`3.22×`** |
| **`32c, P=16`** | 257.8K tx/s | **1,188.7K tx/s (1.19M tx/s)** | **`4.61×`** |

---

## 3. Catching Real Bugs Before Promotion: Torn-Read `MSET` & ACL Bypass

Running our full E2E suite and Round 2 security audit before nightly promotion caught two critical bugs:

1. **100%-reproducible cross-shard pipelined `MSET` torn reads (`test_cross_shard_mget_sees_mset_and_exec_whole_e2e`):**
   - **Root cause:** Single-command `MSET` went through `router.mset_atomic()` (protected by `XShardKeyWriteGuard`), whereas pipelined `[MSET, PING]` hit `write_fast_path && Command::Mset` in `src/connection/squash.rs` **without acquiring `XShardKeyWriteGuard`**, causing 40%–99% torn reads against concurrent `MGET`s.
   - **Fix:** Kept 1-RTT `MSET` pipeline folding **under `folded_mset_guards: SmallVec<[XShardKeyWriteGuard; 4]>`** held until `flush_remote_batches_for` finishes, added stripe-overlap checks against `pending_mget_snaps`, widened `KEY_STRIPES` to **65,536 stripes** (512 KiB, still `u16`-indexed) to eliminate birthday-paradox false conflicts, and sharded `XSHARD_LOCKFREE_WRITERS` per core.
   - **Result:** Torn reads dropped from `~6,000 / 13,000` to **`0 / 13,000` (100% pass)** for both `MSET` and `EXEC`.
2. **Round 2 Security Hardening:**
   - Closed a parallel `EXEC` ACL bypass in `src/connection/tx.rs` by adding `&& !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)` to `can_parallel` when the `default` user has custom ACL restrictions.
   - Added `MAX_JSON_PATH_SEGMENTS = 128` in `src/json.rs` (with unit test) to prevent stack/CPU exhaustion on maliciously deep JSONPath queries.

---

---

# Part 11: Inside Search, Vector/Semantic Cache, Pub/Sub, and Self-Driving Auto-Tune


Parts 1–10 covered Rudis's core engine: `io_uring`, the 40-byte `RudisFlatTable`, fork-less snapshots,
cluster autoscaling, NVMe tiering, and striped transactions. Real production workloads, however,
rely on three subsystems whose architectures diverge sharply between single-threaded Redis/Valkey,
Dragonfly, and a thread-per-core Rust engine:

1. **Full-Text & Vector Search (`FT.*` / HNSW / Product Quantization / Semantic Cache)** (`src/search.rs`, `src/vector.rs`)
2. **Pub/Sub & Redis 7 Sharded Messaging (`PUBLISH` / `PSUBSCRIBE` / `SPUBLISH`)** (`src/pubsub.rs`, `src/router.rs`)
3. **Self-Driving Operations (`Auto-Configure`, `AUTOTUNE`, `TS.*` Self-Metrics, and `AUTOTUNE DIAGNOSE`)** (`src/autoconfig.rs`, `src/autotune.rs`, `src/timeseries.rs`)

Below we break down how each subsystem works internally, how it differs from Redis/Valkey and
Dragonfly, and the explicit engineering trade-offs we chose.

---

## 1. Search & Vector Engine (`src/search.rs`, `src/vector.rs`)

### How Rudis Differs from RediSearch, Valkey-Search, and Dragonfly

| Design Axis | RediSearch (C Module) | Dragonfly Search | Rudis (`src/search.rs` + `src/vector.rs`) |
|---|---|---|---|
| **Integration** | External C module (`RM_*` API + global GIL-like locks) | Native C++ per-shard index | **Native Rust**, compiled directly into the engine (zero FFI/module boundary) |
| **Index Partitioning** | Single global inverted + HNSW index (mutex-guarded) | Shard-local inverted + HNSW, scatter-gather query | **Shard-local** inverted + HNSW/Flat/PQ indexes; parallel scatter-gather + top-K merge |
| **Vector Data Types** | `FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16` | `FLOAT32` | **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, `UINT8`** |
| **Memory Compression** | Raw float vectors (high RAM) | Raw float vectors | Built-in **Scalar Quantization (`INT8`) + Product Quantization (`PQVector`, 8×–32× RAM reduction)** |
| **LLM Semantic Cache** | External app logic / LangChain wrapper | External | **First-class `SEMANTIC.*` command family** (`SemanticCache` with TTL & scope isolation) |

### How a Hybrid `FT.SEARCH` Executes

When a key matching an index's `PREFIX` is written (`HSET` or `JSON.SET`), the **owning shard**
updates its local inverted index (`Text` with BM25 term frequencies, `Numeric` sorted range map,
`Tag` set index) and its local vector index (`HnswIndex` / `FlatIndex` / `ProductQuantizer`) **on the
same core, with zero cross-shard locking**:

```text
FT.SEARCH idx "(@region:{us-west} @price:[10 50])=>[KNN 10 @vec $BLOB]"
   │
   ├──► Shard 0: filter local Tag/Numeric -> HNSW local top-10
   ├──► Shard 1: filter local Tag/Numeric -> HNSW local top-10
   │      ... (all N shards execute in parallel on N physical cores)
   └──► Shard N-1: filter local Tag/Numeric -> HNSW local top-10
           │
           ▼
   Coordinator merges N × 10 candidates -> global exact top-10
```

### Trade-Offs

- **Why shard-local indexes instead of one global HNSW graph?**
  - **Pro**: Indexing writes scale linearly with CPU cores (zero global write lock), and every
    `FT.SEARCH` automatically parallelizes across all cores (giving near-linear speedup on large
    vector scans).
  - **Trade-off**: Each shard must return `K` local candidates (not `K/N`) to guarantee exact global
    top-K recall, so very small datasets (`< 1,000` docs) pay a small scatter-gather overhead
    (~15–30 µs) compared to a single-thread lookup.
- **Why Product Quantization (`ProductQuantizer` + k-means codebooks)?**
  - A 1,536-dimensional `FLOAT32` embedding takes **6,144 bytes** raw. At 10M vectors, that is
    **61.4 GiB** of RAM. Splitting into sub-vectors quantized to 8-bit centroids (`PQVector`) cuts
    vector RAM by **8×–32×** while keeping recall >90% via fast asymmetric distance lookup tables
    (ADC) — making million-scale vector search practical on a single box.

---

## 2. Thread-per-Core Pub/Sub (`src/pubsub.rs`, `src/router.rs`)

### The Core Problem

In single-threaded Redis/Valkey, `PUBLISH` simply looks up one global hash table `pubsub_channels`
and writes frames to every subscribed client socket on that same thread.

In a **shared-nothing thread-per-core** server, a publisher may land on Shard 0 while subscribers
sit on Shards 3 and 7. Two naive designs fail:
1. **Unconditional broadcast to all shards**: every `PUBLISH` wakes all $N$ cores even when only 1
   shard has a subscriber — throughput collapses as core count grows.
2. **One global `RwLock<HashMap<Channel, Subscribers>>`**: reintroduces cross-core cache-line
   bouncing on every `SUBSCRIBE`/`UNSUBSCRIBE`/`PUBLISH`.

### Rudis's Solution: Striped Lock-Free Presence Bitmask + Shard-Local Registries

Each shard keeps its subscriber map (`PubSubHub.channels`, `.patterns`, `.shard_channels`) **100%
thread-local (`RefCell`, zero locks)**. To let any publisher skip shards with zero matching
subscribers, Rudis maintains a tiny **striped atomic presence bitmask**:

```text
PUBLISH "orders:us" payload   (arrives on Shard 0)
   │
   ├── 1. Hash channel -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. Load 1 atomic u64: mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      Suppose mask = 0b0000_1000_0001  (only Shards 0 and 7 have subscribers!)
   ├── 3. Deliver locally on Shard 0 (zero-copy Bytes refcount clone)
   └── 4. Send SPSC mailbox message ONLY to Shard 7!
          (Shards 1, 2, 3, 4, 5, 6 are NEVER woken!)
```

And for **Redis 7 Sharded Pub/Sub (`SPUBLISH` / `SSUBSCRIBE`)**:
- Channels are bound to a single hash slot (`CRC16(channel) % 16384`) → **exact point-to-point
  routing to 1 shard**, zero bitmask scan, zero fan-out, and zero interference with `PSUBSCRIBE`
  patterns.

### Trade-Offs

- **False positives vs. zero locks**: Because the presence bitmask hashes channels into fixed
  stripes, two unrelated channels can occasionally share a stripe bit — causing at most one extra
  no-op shard check, **never** a dropped message (zero false negatives).
- **Pattern subscriptions (`PSUBSCRIBE`)**: Glob patterns cannot be hashed by exact channel name, so
  `PATTERN_PRESENCE` tracks per-shard pattern presence as a single unstriped bitmask. Shards with
  zero `PSUBSCRIBE` clients are still skipped in 1 atomic read.

---

## 3. Self-Driving Operations: Auto-Configure, `AUTOTUNE`, `TS.*`, and `AUTOTUNE DIAGNOSE`

Classic Redis and Valkey ship with conservative single-core defaults (`maxmemory 0`, no CPU
pinning, no NUMA awareness, no built-in time-series self-observability) — requiring operators to
manually calculate core counts, avoid SMT hyper-threads, reserve NIC IRQ cores, tune `somaxconn`
and `RLIMIT_NOFILE`, and deploy external Prometheus + Grafana stacks just to diagnose a latency
spike.

Rudis embeds a self-driving operational layer directly into the binary:

| Capability | Module | What It Does Automatically |
|---|---|---|
| **Hardware Auto-Configure** (default ON) | `src/autoconfig.rs` | Probes physical cores vs. SMT siblings, NUMA nodes, `/proc/interrupts` IRQ-heavy cores, `sched_getaffinity`, and cgroup v1/v2 CPU & RAM limits. Pins shards strictly to distinct physical cores, stays NUMA-local, reserves the busiest IRQ cores for OS/NIC, applies `MPOL_PREFERRED` NUMA memory policy per shard, sets Linux `SO_INCOMING_CPU` + `somaxconn` backlog + `RLIMIT_NOFILE`, and warns/overrides unsafe `--threads`/`--maxmemory`. |
| **Built-In `TS.*` Self-Metrics** | `src/timeseries.rs` | Feeds 10 live 1-second server metrics (`rudis:metrics:ops_per_sec`, `mem_pressure_pct`, `evicted_per_sec`, `hit_ratio_pct`, `connected_clients`, `slowlog_delta`, etc.) into standard RedisTimeSeries keys (`TS.GET`, `TS.RANGE`, `TS.MGET`, `TS.MRANGE`, `TS.QUERYINDEX source=rudis`) AND exports them to Prometheus `/metrics`. |
| **Closed-Loop Auto-Tuning** | `src/autotune.rs` | 4 safety levels (`off \| observe \| suggest \| auto`) with hysteresis + 30s cooldown + audit log (`AUTOTUNE HISTORY`). Emits 6 `WARNING` anomaly alerts and safely auto-tunes `hot-key-cache`, `hot-slot-rebalance`, `cross-shard-spin`, `string-compression` (adaptive LZF at `>=80%` RAM), and `tiered-offload-threshold`. |
| **Zero-Overhead Slow Diagnosis** | `src/slowlog.rs` + `src/autotune.rs` | Runs **strictly on the slow-only path** (`duration_us >= slowlog-log-slower-than`, **0 ns overhead** on fast commands). Classifies every slow command into concrete root causes (`O_N_FULL_SCAN`, `LARGE_BATCH_OR_PAYLOAD`, `LUA_SCRIPT_EXECUTION`, `MULTI_KEY_CROSS_SHARD`, `MEMORY_PRESSURE_EVICTION`, `HIGH_CONCURRENCY_CONTENTION`, `EVENT_LOOP_OR_OS_STALL`) via `AUTOTUNE DIAGNOSE` and structured `AUTOTUNE REPORT` JSON. |

The `AUTOTUNE REPORT` JSON snapshot is intentionally shaped so that either a human operator, an
external dashboard, or a future local small language model (SLM) can inspect hardware topology,
60-second trends, alerts, tuning history, and slow-query root-cause breakdowns in a single call.

### Verified Release Benchmarks (Adaptive LZF & Live Valkey Migration)

- **Adaptive LZF String Compression (`100,000 × ~1 KiB` realistic JSON, 4 threads, release build):**

| Mode | `used_memory` | Process RSS | `SET 100K` | `GET 10K` |
|---|---:|---:|---:|---:|
| `string-compression no` (default) | 105.97 MiB | 134.32 MiB | 0.721 s | 46.2 ms |
| `string-compression yes` (or auto at `>=80%` RAM) | **20.34 MiB (−80.8%)** | **47.77 MiB (−64.4%)** | 0.810 s | **49.9 ms** |

- **Live Zero-Downtime Migration from Valkey (`201,208` keys / `132.58 MB`, 8 threads, release build, streaming incremental RDB, `scripts/test_valkey_migration.py`):**
  - **Valkey → Rudis:** **`0.201 s` full sync (658.9 MB/s, 1.06× faster than Dragonfly)**, **`0.39 ms` cutover** (**75× faster** than Dragonfly's `29.20 ms`), **0 lost live writes**, reverse-replication rollback verified.
  - **Valkey → Dragonfly:** `0.214 s` full sync (`620.7 MB/s`), `29.20 ms` cutover, 0 lost live writes.
  - At **501,344 keys / 332.91 MB**: Rudis **0.536 s (620.6 MB/s)**, `0.23 ms` cutover vs. Dragonfly `0.528 s (630.9 MB/s)`, `20.53 ms` cutover (**89× faster cutover**).

---

# Part 12: Lua Without Global Locks, Streams, Native JSON, Probabilistic Structures, and Streaming RDB


In [Part 11](11-search-vector-and-pubsub-internals.md) we explored Search/Vector, Pub/Sub, and
self-driving Auto-Tune. This final subsystem deep-dive covers four more high-value modules where
Rudis's shared-nothing Rust architecture diverges sharply from single-threaded Redis/Valkey and
C++ Dragonfly:

1. **Per-Shard Lua VMs, No-Convoy Cross-Shard VLL, and Sandbox Hardening** (`src/scripting.rs`)
2. **Streams (`XADD` / `XREADGROUP` / `XREAD BLOCK`) on `io_uring`** (`src/table.rs`)
3. **Native JSON (`JSON.*`) & Probabilistic Structures (`BF.*` / `CF.*` / `CMS.*` / `TOPK.*`)** (`src/json.rs`, `src/probabilistic.rs`)
4. **Zero-Disk Streaming Incremental RDB & Parallel Shard-to-Shard `DFLY FLOW`** (`src/redis_rdb.rs`, `src/replication.rs`)

---

## 1. Per-Shard Lua VMs & Cross-Shard Atomicity (`src/scripting.rs`)

### How Rudis Differs from Redis/Valkey and Dragonfly

| Design Axis | Redis / Valkey | Dragonfly | Rudis (`src/scripting.rs`) |
|---|---|---|---|
| **Lua VM Ownership** | 1 global Lua 5.1 VM on the single main thread | Per-shard VMs; multi-shard scripts take a global coordinator barrier | **1 private Lua VM per shard core** (zero global VM lock) |
| **Single-Shard `EVAL`** | Serializes behind every other command | Local on owning shard | **100% local on owning core**, scaling linearly across all physical cores |
| **Multi-Shard `EVAL`** | Trivially atomic (1 thread) | Global hop / barrier across shards | **No-convoy VLL** key-stripe reservations (`KeyTxLocksGuard`, **89K/s**, **7.00× Dragonfly** on 8 cores) |
| **Sandbox Hardening** | Basic `os`/`io` removal | Basic sandbox | Strict sandbox: strips `os`/`io`/`debug`/`dofile`/`loadfile`, enforces instruction & memory ceilings, isolates panics |

### Trade-Offs

- **Single-shard fast path vs. undeclared keys**: When all declared `KEYS[1..n]` map to one shard
  (the 99% case with `{hash_tag}`), Rudis runs the script directly against `LocalDb` with zero
  cross-core hops. For multi-shard scripts, Rudis acquires sorted per-key stripe locks (`VLL`)
  across only the touched keys — avoiding global stop-the-world barriers while preserving full
  serializability.
- **Deterministic replication**: Like Redis 7+, Rudis replicates the **deterministic write effects**
  of a Lua script wrapped in a single `MULTI ... EXEC` block rather than re-running non-deterministic
  script bodies on replicas.

---

## 2. Streams (`XADD` / `XREAD` / `XREADGROUP`) on `io_uring`

In single-threaded Redis, blocking `XREAD BLOCK` simply parks client file descriptors on a global
wait-list keyed by stream name. In a thread-per-core engine, a blocked reader may live on Shard 2
while `XADD` arrives on Shard 5.

- **Ownership & Routing**: Each stream key lives on its owning shard (`target_shard(key)`).
  Non-blocking `XADD` / `XRANGE` / `XACK` / `XCLAIM` run lock-free on the owning core.
- **Blocking `XREAD BLOCK` / `XREADGROUP BLOCK`**: Waiters register lightweight async notification
  channels with the owning shard(s) and suspend as Monoio coroutines on their own `io_uring` loop
  (**zero OS thread-per-waiter**). The moment `XADD` appends an entry, the owning shard signals only
  the waiting channels for that stream key, waking clients in microseconds.
- **Trade-Off**: Multi-stream `XREAD BLOCK` across keys on different shards registers a tiny waiter
  handle per touched shard and cancels sibling handles on first wakeup — slightly more bookkeeping
  than single-threaded Redis, in exchange for full multi-core throughput on independent streams.

---

## 3. Native JSON & Probabilistic Data Structures (`src/json.rs`, `src/probabilistic.rs`)

In Redis, `JSON.*`, Bloom Filters (`BF.*`), Cuckoo Filters (`CF.*`), Count-Min Sketch (`CMS.*`),
and Top-K (`TOPK.*`) are **separate external C modules** (`RedisJSON`, `RedisBloom`), each adding
FFI marshalling overhead, separate build/deployment artifacts, and module-specific RDB/AOF glue.

Rudis compiles all of them **natively in Rust** directly inside the core engine:
- **Zero module boundary**: Values live directly in the shard's `ShardDb`, serialize natively into
  RDB snapshots and AOF logs, and replicate identically across `PSYNC2`, `DFLY FLOW`, and `ASM` slot
  migrations.
- **Hardened against adversarial inputs**: `JSON.*` enforces `MAX_JSON_PATH_SEGMENTS = 128` and
  bounded recursion depth to prevent stack-overflow DoS on deeply nested JSONPath queries;
  probabilistic filters validate capacity/error-rate bounds up front so hostile parameters cannot
  trigger multi-gigabyte OOM allocations.
- **Trade-Off**: Compiling these families into one binary slightly increases binary size (~2 MB),
  and they are gated behind `--enable-experimental-commands yes` when strict vanilla-Redis-only
  surface area is desired.

---

## 4. Zero-Disk Streaming Incremental RDB & Parallel `DFLY FLOW` (`src/redis_rdb.rs`, `src/replication.rs`)

When migrating from Valkey/Redis or bootstrapping a new replica, classic full-sync pays two stacked
penalties:
1. Spool the entire RDB to a temp file on disk and sit idle until EOF;
2. Have every shard scan 100% of the RDB from byte 0, skipping $(N-1)/N$ of the keys.

Rudis eliminates both with two complementary paths:

```text
External Migration (Valkey / Redis -> Rudis via PSYNC2):
  TCP chunks -> StreamingRdbDemuxer (incremental CRC64, ZERO LZF decompression on shard 0)
                  ├──► Shard 0: decompress LZF (SIMD memset/memcpy) + insert into staging ShardDb
                  ├──► Shard 1: decompress LZF + insert in parallel
                  └──► ... Shard N-1  ──► OP_EOF + CRC64 OK ──► atomic swap!

Internal Replication (Rudis <-> Rudis via DFLY FLOW, `CONFIG SET repl-parallel-flows yes`):
  Master Shard 0 ──TCP flow 0──► Replica Shard 0 (direct load into staging ShardDb, zero re-hash!)
  Master Shard 1 ──TCP flow 1──► Replica Shard 1 (direct load into staging ShardDb, zero re-hash!)
  ...
  Master Shard N-1 ─TCP flow N-1─► Replica Shard N-1 (100% parallel full sync + parallel live stream!)
```

- **Vectorized LZF decompression**: Replacing byte-by-byte `Vec::push` with safe Rust SIMD
  `resize` (`memset` for `back == 1`), `extend_from_within` (`memcpy` for `back >= len`), and
  exponential doubling cut RDB load CPU by **>3×** and dropped Adaptive LZF `GET` overhead to just
  +8% while saving **−80.8% `used_memory` / −64.4% RSS** on JSON workloads.
- **Real measured outcome**:
  - **Valkey → Rudis live migration (`201K` keys / `132.6 MB`, 8T release)**: dropped from **`0.331 s` (400.6 MB/s)** → **`0.201 s` (658.9 MB/s, 1.06× faster than Dragonfly)** with **`0.39 ms` cutover (75× faster)** and verified reverse-replication rollback!
  - **Rudis → Rudis full sync (`200K × 512 B` / `112.5 MiB`, 8T→8T release)**: streaming incremental `PSYNC2` jumped from `0.257 s` (436.5 MiB/s) → **`0.159 s` (707.3 MiB/s, +62%)**, and shard-to-shard direct-load `DFLY FLOW` jumped from `0.400 s` (280.7 MiB/s) → **`0.301 s` (374.2 MiB/s, +33%)**.
