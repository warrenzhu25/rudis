> **Language:** **English** | [中文](zh-CN/01-thread-per-core-and-io-uring.md)

# Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh

*Part 1 of [How Rudis Works Internally](README.md).*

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

> **For non-Rust readers (`Rc<RefCell<T>>` vs. `Arc<Mutex<T>>` / `Arc<RwLock<T>>`):**
> - `Arc<Mutex<T>>` / `Arc<RwLock<T>>` are **cross-thread** shared handles: every clone/drop executes an atomic CPU bus instruction (`lock xadd`), and every read/write acquires a lock — causing expensive cross-core cache-line bouncing (tens of nanoseconds per op) under contention.
> - `Rc<RefCell<T>>` is a **single-thread-only** handle (`!Send`): reference counting is a plain integer `+1`/`-1` (~1 ns, stays in L1 cache, zero atomic instructions, zero OS locks), and Rust's compiler refuses to compile any code that accidentally sends it to another thread. That gives us shared-nothing speed *and* compile-time safety.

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
