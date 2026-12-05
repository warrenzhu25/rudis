> **Language:** **English** | [中文](zh-CN/how-rudis-works-internally-full.md)

# How Rudis Works Internally (Complete Edition)

*All 8 parts merged into a single document. For individual chapters, see [README.md](README.md).*

---

# Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh


Suppose you rent a 32-core AMD EPYC VM, pin a Redis-compatible server to 16 physical cores, and
point `memtier_benchmark` at it from the other 16 cores with 64 connections and a pipeline depth of
16. If the server is Valkey 9.2 with `--io-threads 16`, something revealing happens: `GET` scales
respectably to 1.31 million ops/sec, but `SET` hits a wall at **563,486 ops/sec**. Fifteen cores
are busy parsing sockets and formatting replies, yet every single mutation still queues behind one
command-execution thread.

That single-thread bottleneck is the oldest design tension in the Redis ecosystem. Redis's
single-threaded event loop is *why* multi-key commands (`MGET`, `MSET`, `MULTI/EXEC`, Lua) are
effortlessly atomic — there is simply nobody else running. The moment you try to execute commands
on 16 cores at once, you have to choose between two hard worlds: either put locks around a shared
hash table (and watch cache lines bounce across cores until throughput collapses), or partition the
keyspace so that each core owns its own slice exclusively and cores talk only by passing messages.

Rudis chooses the second world — a **shared-nothing, thread-per-core architecture** in Rust on
Linux `io_uring`, inspired by Seastar and Dragonfly, while keeping standard Redis wire protocols
(`RESP2`/`RESP3`, `PSYNC2`, and Redis Cluster). In this first part of the series, we will walk
through how a Rudis core boots and stays statically lock-free, trace a real pipelined request from
`socket.read()` across the cross-shard mesh and back, unpack the 4-atomic seqlock that rescued us
from a **−98% `MSET` throughput collapse**, and look honestly at both where Rudis beats Dragonfly
and Valkey — and where it still pays a cross-core tax.

---

## Three Ways to Use 16 Cores

Before looking at Rudis's internals, it helps to contrast the three architectures side by side. Each
one makes a deliberate bet about what is expensive on modern multicore hardware.

| Dimension | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **Execution model** | 1 command thread + N I/O threads | Shared-nothing C++ fibers (Helio) on `io_uring` | Shared-nothing Rust async tasks (Monoio) on `io_uring` |
| **Connection balancing** | Main thread `accept()` → round-robin to I/O threads | Per-thread `SO_REUSEPORT` | Per-core `SO_REUSEPORT` (kernel 4-tuple hash) |
| **Cross-shard RPC** | None (one thread owns the whole keyspace) | Proactor fiber messages + VLL locking | Lock-free per-core-pair SPSC ring mesh + `remote_batches` squashing |
| **Cross-shard `MGET`/`MSET`** | Trivial (single-threaded) | VLL locks across touched shards | Optimistic 4-atomic seqlock (`XShardWriteGuard`) with VLL fallback |
| **Replication wire** | Single-conn `PSYNC` + dual-channel | Custom per-shard `DFLY FLOW` | Standard Redis `PSYNC2` + dual-channel (+ master-side `DFLY FLOW`) |

Valkey bets on simplicity and zero cross-core coordination: if your workload is read-heavy or fits
inside one core's command budget, Valkey pays zero inter-thread hop latency. Dragonfly bets on
shared-nothing C++ fibers with Very Lightweight Locking (VLL) and a custom per-shard replication
protocol. Rudis makes a third bet: shared-nothing Rust async tasks on `io_uring`, aggressive
per-shard pipeline squashing so multi-command batches pay at most one parallel fan-out, optimistic
lock-free cross-shard `MSET`s, and wire-level compatibility with standard Redis `PSYNC2` and
Cluster tooling.

---

## Inside a Single Rudis Core

When Rudis starts (`src/server.rs`), it spawns `N` worker OS threads (`--threads`, defaulting to
`min(available_cores, 8)`) and pins thread `i` to physical core `i`. From that moment on, every
worker core is a self-contained mini-database with its own event loop, its own listening socket,
and its own slice of the keyspace.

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

Three implementation choices make this architecture surprisingly clean in Rust.

First, **connection ingress has no coordinator**. Every core binds its own `SO_REUSEPORT` TCP
listener on port `6379` (and, when `--unixsocket` is configured, shares a Unix domain socket
listener — using Linux `/proc/self/fd` binding when socket paths exceed `SUN_LEN`). The Linux
kernel hashes each incoming TCP 4-tuple and wakes the owning core's `accept` loop directly. No
central acceptor thread ever becomes a bottleneck.

Second, **each core runs a thread-local Monoio `io_uring` reactor**. Unlike Tokio's work-stealing
executor — which requires every future and state object to be `Send + 'static` and encourages
`Arc<Mutex<...>>` — Monoio is strictly single-threaded per core. Every client connection is spawned
as a `!Send` task with `monoio::spawn`. Because `LocalDb` is wrapped in `Rc<RefCell<LocalDb>>`
rather than `Arc<RwLock<...>>`, the Rust type system *statically forbids* any other core from
touching Shard `i`'s hash table, NVMe tier file, or Pub/Sub table. Zero atomics, zero locks, and
zero chance of accidentally introducing a data race on the hot path.

What happens when `io_uring` isn't available — for instance inside Docker's default seccomp
profile, which blocks `io_uring_setup` with `EPERM`, or on an older Linux kernel? At boot, Rudis
probes `io_uring` once; if setup fails, every core transparently starts Monoio's legacy `epoll`
driver and prints an explicit notice in the startup banner. That fallback is tested in CI by
injecting `EPERM` into `io_uring_setup`, and it runs live on every release inside our Docker smoke
test.

Third, **routing computes the key hash once and carries it across the mesh**. When Core 0 parses a
command targeting `key`, `Router::target_shard_and_hash(key)` computes a single 64-bit hash `h`
(respecting Redis Cluster `{hash_tag}` braces when present) and maps it to `target = shard_for_hash(h)`.
If `target == 0` (which happens `1/N` of the time), Core 0 borrows its local `RefCell<LocalDb>`
and executes synchronously in nanoseconds. If `target != 0`, Core 0 sends `(slot, key_hash, Command)`
into its dedicated SPSC ring to Core `target` and awaits a 64-byte stack-allocated `CompactResp`
reply. Passing `key_hash` across the ring means the owning shard jumps straight to its SIMD bucket
probe without hashing the key a second time.

---

## The Cross-Shard Tax — and How Pipeline Squashing Defeats It

On a 16-core server, **15 out of every 16** single-key commands arrive on the wrong core. If a
client sends a 16-command pipeline and Rudis dispatches each command one by one across the mesh, the
ingress core pays 15 separate channel wakeups, 15 cache-line bounces, and 15 async poll cycles.
That naive design would be slower than Valkey.

Rudis avoids this by turning every socket read into a **single batched fan-out** inside
`src/connection/client_loop.rs` and `src/connection/squash.rs`.

Let's trace what actually happens when a client sends a 5-command mixed pipeline in one TCP packet
to Core 0:

```text
[0] SET user:101 "alice"       -> owns Shard 3
[1] MGET k:a k:b k:c           -> k:a on Shard 3, k:b on Shard 1, k:c on Shard 0
[2] DEL tmp:1 tmp:2            -> tmp:1 on Shard 1, tmp:2 on Shard 3
[3] GET user:101               -> owns Shard 3
[4] INCR hits                  -> owns Shard 0
```

First, `client_loop.rs` drains everything currently buffered in the socket up to
`MAX_DRAIN_BATCH_CMDS` (`1024` commands) and `MAX_DRAIN_BATCH_BYTES` (`1 MiB`), parsing all five
commands in a single pass. If the batch contains no transaction/blocking/control commands
(`!has_special`), it enters `try_squash_pipeline`.

Now `squash.rs` walks the five commands once linearly, maintaining a `responses: Vec<CompactResp>`
array and one reusable `remote_batches[target_shard]` vector per peer shard:

1. **`[0] SET user:101 "alice"`** targets Shard 3 (remote). Instead of sending it immediately, Core
   0 appends `(slot=0, hash, Command::Set { ... })` to `remote_batches[3]` and marks Shard 3 dirty.
2. **`[1] MGET k:a k:b k:c`** is a multi-key command spanning three shards. Rather than running a
   separate cross-shard RPC, `squash.rs` **folds it into the same batch**. It allocates three
   scratch slots (`5, 6, 7`) at the tail of `responses[]` and records `(orig_idx=1, start=5, len=3)`
   in `folded_mgets`. `k:c` lives on Core 0, so Core 0 reads it straight from `local_db` into
   `responses[7]`. `k:a` and `k:b` are pushed as plain `Command::Get` entries onto
   `remote_batches[3]` (slot 5) and `remote_batches[1]` (slot 6).
3. **`[2] DEL tmp:1 tmp:2`** uses the exact same folding trick: two scratch slots (`8, 9`) are
   allocated, `(orig_idx=2, start=8, len=2)` is pushed to `folded_int_sums`, and single-key `Del`
   commands land in `remote_batches[1]` and `remote_batches[3]`.
4. **`[3] GET user:101`** appends to `remote_batches[3]` (slot 3) — right behind `[0] SET user:101`!
5. **`[4] INCR hits`** lives on Core 0 and executes inline into `responses[4]`.

At the end of the loop, Core 0 calls `flush_remote_batches`: **exactly two messages** leave Core 0
in parallel — one batched `ShardMessage` to Shard 1 (carrying 2 commands) and one batched
`ShardMessage` to Shard 3 (carrying 4 commands). Notice why `[3] GET user:101` is guaranteed to see
`"alice"` from `[0] SET user:101` without inserting any barrier flush: every per-shard ring is
**strictly FIFO**, so Shard 3 executes the four commands in `remote_batches[3]` in exact arrival
order.

When Shard 1 and Shard 3 reply, Core 0 stitches `folded_mgets` (`responses[5..8]`) into a RESP
array at `responses[1]`, sums `folded_int_sums` (`responses[8..10]`) into an integer at
`responses[2]`, serializes `responses[0..5]` into a single contiguous write buffer, and issues one
`io_uring` `write_all`. Five commands across three cores, including two multi-key commands,
completed in **one parallel round trip and one socket write**.

That folding machinery is why, on 16 cores, Rudis reaches **1,021,404 ops/sec on 10-key `MGET`**
(+141% over Dragonfly v2.1 and +189% over Valkey 9.2) and **851,234 ops/sec on 10-key `DEL`**
(+111% over Dragonfly v2.1).

---

## Rescuing a −98% Collapse: The 4-Atomic Cross-Shard Seqlock

Pipeline squashing handles fast-path batches, but standalone cross-shard `MSET` and `MGET` have an
additional semantic requirement: **snapshot isolation**. If Client A runs `MSET k1 new1 k2 new2`
where `k1` is on Shard 0 and `k2` is on Shard 1, Client B running `MGET k1 k2` must never observe
`(new1, old2)`.

Our first implementation took Dragonfly-style VLL (Very Lightweight Locking) locks on every shard
touched by either `MGET` or `MSET`. It was 100% correct — and a performance disaster. Under
concurrent `MSET` traffic, every 10-key `MSET` touched nearly every shard in the server, so every
`MSET` serialized behind every other `MSET`. Throughput **dropped by 98%**.

The insight that fixed it (`src/router.rs:456-520`) is that `MSET` rarely needs to serialize
against *other `MSET`s* (two concurrent `MSET`s on disjoint keys are completely independent, and
Redis gives no ordering guarantee between two unsynchronized concurrent writes). We only need
`MGET` to know whether a cross-shard write overlapped with its read — which is a textbook
**optimistic seqlock**, paired with a VLL fallback so heavy write traffic can never starve a
reader.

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

Look closely at the **ordering** of those first two lines in `lock_free()`, because reversing them
would introduce a subtle concurrency bug. A writer *first* increments `XSHARD_LOCKFREE_WRITERS`
with `SeqCst` and *then* loads `XSHARD_LOCKED_READERS` with `SeqCst`. Meanwhile, a reader falling
back to locks (`XShardLockedRead::begin`) does the exact mirror image: it *first* increments
`XSHARD_LOCKED_READERS` with `SeqCst` and *then* loops while `XSHARD_LOCKFREE_WRITERS > 0`
(sleeping 20 µs per iteration on `monoio::time::sleep` so it never blocks its reactor).

Because both sides use `SeqCst` in a classic Dekker store-then-load pattern, it is mathematically
impossible for a reader to believe all lock-free writers have drained while a new lock-free writer
slips past `XSHARD_LOCKED_READERS == 0`. Either the writer sees `XSHARD_LOCKED_READERS > 0` and
backs off to VLL locks, or the reader sees `XSHARD_LOCKFREE_WRITERS > 0` and waits for that writer
to finish and drop its guard.

In the steady state, `XSHARD_LOCKED_READERS` is `0`:
- Concurrent `MSET`s call `lock_free()`, bump `XSHARD_EPOCH` on entry and drop, and execute across
  shards with **zero locks**, scaling linearly with core count.
- `MGET` snapshots `(XSHARD_EPOCH, XSHARD_WRITERS)` before and after its parallel shard fetch. If
  `writers_before == 0` and `epoch_before == epoch_after`, no cross-shard write overlapped — done
  in one round trip with zero locks.
- Only if a reader loses the race `XSHARD_READ_ATTEMPTS` (3) times in a row does it enter
  `XShardLockedRead::begin()`, drain lock-free writers, and take VLL locks in canonical shard-ID
  order (preventing deadlocks) for that single read.

---

## Inside `MGET` and `MSET`: Why Rudis Beats Dragonfly by +141%

On 16 cores, `MGET 10 random keys, pipeline 8` is where Rudis opens its widest gap in the entire
benchmark suite: **1,021,404 ops/sec vs. Dragonfly v2.1's 423,544 ops/sec (+141.2%)** and Valkey
9.2's 352,942 ops/sec (+189%). That lead is not an accident of compiler flags — it comes from how
Rudis structures `MGET` and `MSET` across **two distinct paths** (`src/connection/squash.rs` and
`src/router.rs:2387-2755`) and what it deliberately avoids doing on every command.

### Path A: Pipelined `MGET` / `MSET` Folding (`src/connection/squash.rs`)
Think about what `MGET 10 random keys, pipeline 8` actually puts on the wire: a single TCP `read()`
delivers **8 `MGET` commands = 80 random keys** spread across 16 shards.

In a naive shard-per-core engine — or an engine that creates one multi-shard `Transaction`
coordinator per command — those 8 `MGET`s become **8 separate multi-shard transactions**, each
allocating a coordinator, acquiring shard locks or scheduling barriers, sending ~8 remote messages
(`~64` messages total), and waiting on 8 separate completion barriers.

Rudis does the exact opposite. As we saw in the pipeline trace above, `try_squash_pipeline`
**dissolves all 8 `MGET`s into one flat per-shard fan-out**: all 80 keys are bucketed by target
shard into the same `remote_batches[0..16]` array, local keys execute immediately on the ingress
core, and **at most 15 batched messages** leave the core for the *entire* 8-command pipeline. All
8 `MGET`s share **one single cross-core round-trip stall** instead of 8.

### Path B: Standalone Scatter-Gather (`begin_mget_resp` / `begin_mset`, `src/router.rs`)
Even when a client sends a standalone (unpipelined) `MGET` or `MSET` — or calls `write_mget_resp_atomic`
/ `mset_atomic` — Rudis splits execution into a non-blocking **dispatch phase** (`begin_mget_resp`
/ `begin_mset`) and a **completion phase** (`finish_mget_resp` / `finish_mset`) engineered for
zero wasted work:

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

Five subtle implementation details compound together here:

1. **Zero-copy disjoint result slots (`UnsafeCell<Option<Bytes>>`):** When remote Shard 4 finishes
   looking up its 2 keys (say original indices `2` and `7`), it does *not* allocate a reply `Vec`
   to send back over a channel. It writes its `Option<Bytes>` directly into `descriptor.results[2]`
   and `descriptor.results[7]` and decrements `remaining` with `Release` ordering (`finish_shard()`).
   Once the coordinator observes completion (`Acquire`), it reads `results[0..total_keys]` linearly
   with zero intermediate allocation or copy.
2. **Local + remote execution overlap:** Core 0 dispatches all `ScatterMget` / `ScatterMset`
   messages *before* touching its own `local_db`. By the time Core 0 finishes looking up its local
   keys, the remote shards have already begun probing their segments in parallel.
3. **Adaptive spin-before-park (`cross_shard_spin()`):** A cross-core ring hop takes ~1–3 µs.
   Immediately parking the async task on a channel/futex would cost more in wakeup latency than the
   remote lookup itself. `descriptor.wait_completed` spins briefly before falling back to
   `notify_rx.recv().await`.
4. **Thread-local object pooling:** `mget_batch_pool`, `mget_keys_pool`, `mset_batch_pool`,
   `MgetDescriptor`, and notify channels are all recycled on the ingress core — eliminating
   per-command heap churn.
5. **No VLL transaction scheduler on the common path:** Dragonfly's multi-shard `MGET`/`MSET` runs
   through its general VLL `Transaction` machinery (creating a transaction coordinator, scheduling
   hops across shards, and touching per-shard `IntentLock` tables). Rudis skips all of that unless
   a reader actually collides 3 times with a concurrent cross-shard write.

**The honest trade-off:** In Rudis's lock-free `mset_atomic` path, two concurrent, uncoordinated
`MSET`s from different clients that write overlapping keys are not serialized against each other
(though `MGET` is still guaranteed never to see a torn `MSET`). That matches Redis's own contract
for unsynchronized concurrent writes — and if you need strict multi-key ordering between writers,
`MULTI/EXEC` or `{hash_tag}` co-location gives it.

---

## Benchmarks: What 16 Cores Look Like (and Where We Still Lose)

We measure multicore throughput with `scripts/benchmark_multicore_suite.py` on an AMD EPYC 7B13 VM
(16 physical cores for the server, 16 physical cores for `memtier_benchmark`, SMT siblings left
idle, 64 connections, 1 KB values, 3 interleaved 5-second rounds, medians reported) against the
latest **Dragonfly v2.1** and **Valkey 9.2.0** (`--io-threads 16`):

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

Equally important are the two places where Rudis does **not** win:

1. **At 8 cores on unpipelined `SET` and 10-key `DEL`**, Valkey 9.2 edges out Rudis. With fewer
   cores and no pipeline to amortize hops, Valkey's zero-hop single command thread is hard to beat.
2. **At 8 cores on 64 KB–256 KB `SET`**, Rudis sits at **0.82×–0.88×** of Valkey. Why? When a
   128 KB value arrives on Core 0 for a key owned by Core 5, Core 0's `query_buf` allocates the
   backing `Bytes` from Core 0's jemalloc arena, sends it across the ring, and Core 5 eventually
   drops it — incurring a cross-thread jemalloc `free` on 7/8 of writes. Once payloads reach 4 MB
   (such as vLLM KV-cache blocks), raw memory bandwidth dominates allocator overhead and Rudis
   overtakes Valkey (**5.26 GB/s vs. 5.03 GB/s, 1.05×**).

---

## One Subtle Connection-Loop Bug Worth Sharing

While hunting down a 30% flake in Redis's `unit/lazyfree` test (more on the `slowlog` side of that
story in Part 2), we stumbled across a subtle interaction in `client_loop.rs`.

When a client sent a 1.04 MiB `SADD`, the connection's `BytesMut` query buffer doubled to 2 MiB.
Parsing the command called `buf.split_to(1.04 MiB)`, leaving **984 KiB** of spare capacity attached
to the connection. At the end of the batch, our buffer-shrink helper checked:

```rust
if buf.capacity() >= QUERY_BUF_KEEP_BYTES { /* drop and replace with fresh small buf */ }
```

Because `QUERY_BUF_KEEP_BYTES` was `1 MiB`, `984 KiB < 1 MiB` slipped right under the check — so
every connection that had ever seen a 1 MiB command kept nearly a megabyte pinned forever! Lowering
`QUERY_BUF_KEEP_BYTES` to **512 KiB** (`5db23c2`) and flushing jemalloc's thread cache when big
buffers are released (`df147da`) closed that leak completely.

---

## Takeaways

Thread-per-core on `io_uring` gives you huge headroom on 16+ cores, especially for write-heavy and
pipelined workloads, and Rust's `!Send` + `Rc<RefCell<LocalDb>>` makes shared-nothing isolation
enforced by the compiler rather than by convention. The real engineering work isn't spawning `N`
reactors — it is eliminating the per-command cross-core tax through **pipeline squashing**,
keeping cross-shard `MSET`/`MGET` lock-free in the common case with a **4-atomic seqlock**, and
staying obsessive about where memory is allocated and freed across cores.

In [Part 2](02-storage-engine-and-memory.md), we drop one layer deeper into the storage engine
itself: how Rudis packs keys, 40-bit TTLs, and SWAR-compressed values into 40-byte entries inside
16-way SIMD DashTable segments — and how we cut 1 KiB key memory to 15% below Valkey.

---

# Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte


In an in-memory database, **bytes per key is literally your cloud bill**. You can beat every
competitor by 2× on throughput, and production teams will still walk away if storing 100 million
keys costs 30% more RAM. Worse, memory problems rarely show up in a 5-second microbenchmark — they
ambush you at 3 AM as a slow RSS climb, a sudden stop-the-world rehash spike, or a "flaky" test
that turns out to be a 3.5 MiB leak hiding in plain sight.

In [Part 1](01-thread-per-core-and-io-uring.md), we saw how each Rudis core owns a private
`Rc<RefCell<LocalDb>>` with zero locking on the hot path. In this second part, we open up
`src/table.rs` and `src/compact.rs` down to the bit level: how Rudis's extendible-hashing
`RudisFlatTable` eliminates global rehashes, how a single `GET` probes 16 control bytes at once,
how `CompactKey` and `CompactStr` pack keys, 40-bit millisecond TTLs, and SWAR-compressed ASCII
into a compile-time-enforced **40-byte `RudisEntry`**, why Rudis uses **15% less RAM than Valkey
9.2 on 1 KiB values**, and the two real memory bugs we hunted down along the way.

---

## Why Rudis Chose `RudisFlatTable`: Valkey `dict` vs. Dragonfly `DashTable` vs. Rudis

When designing the per-shard hash table, we had three real options on the table: port Redis /
Valkey's classic chained `dict`, clone Dragonfly's displacement-based `DashTable`, or build a
hybrid tailored to Rust's ownership model and fork-less snapshots. Comparing all three side by side
makes it obvious why we chose the hybrid **`RudisFlatTable`** (`src/table.rs:2604`):

| Design Axis | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **Growth / Resize** | Global power-of-two doubling (`ht[0]` → `ht[1]` incremental rehash) | Extendible hashing: split one fixed segment (~48 KiB) | Extendible hashing: split one 1,024-slot `RawSegment` (~48 KiB) + buddy merge |
| **Collision / Probing** | Heap-allocated linked-list chains (`dictEntry*` pointer chasing) | 2-choice 14-slot buckets + cuckoo-like **displacement** + 4 stash buckets | **16-byte SwissTable SIMD** linear group probing + 4 stash slots (no displacement) |
| **Entry Storage** | Separate heap `dictEntry` + `robj` + `sds` allocations | Stored **inline** inside bucket slots | **Decoupled**: 3 B probe metadata (`ctrl` + `slot_idx`) + dense `entries` arena |
| **Empty-Slot Cost** | 8 B bucket pointer + allocator fragmentation | Full bucket slot width (~16–24 B) | **Only 3 bytes** (`1 B ctrl + 2 B slot_idx`) |
| **Snapshot Walk** | Pointer chasing + OS `fork()` | Sparse bucket scan across segments | **Contiguous `Vec<RudisEntry>` scan** (skips zero empty hash slots!) |

### Why Not Valkey's `dict`?
Classic Redis and Valkey store every database in a power-of-two chained hash table. That design is
simple and battle-tested, but every key-value node (`dictEntry`) is a separate heap allocation
chasing pointers across cache lines, and doubling a 50-million-key table keeps both `ht[0]` and
`ht[1]` alive in RAM simultaneously while rehashing slowly drains across millions of commands.

### How `RudisFlatTable` Differs from Dragonfly's `DashTable` — and Why
Both Dragonfly and Rudis use **extendible hashing** (`directory` indexed by the top `global_depth`
bits of the 64-bit hash, pointing to L1/L2-cache-resident segments so splits happen locally in
microseconds with zero global pause). Where they diverge sharply is **inside each segment**:

Dragonfly's `DashTable` stores keys and values *directly inside* fixed-size 14-slot buckets and
uses 2-choice probing plus **displacement** (evicting an existing key to its alternate bucket on
insert) to push bucket load factors up to ~85–90%. That gives DashTable slightly tighter memory on
tiny values — but at the cost of complex displacement mutations and sparser bucket scanning.

Rudis instead decouples **probing** from **storage** inside every `RawSegment` (`SEG_CAP = 1024`,
`STASH_CAP = 4`):

1. **Zero displacement complexity & rock-solid worst-case insert latency:** Probing uses 16-byte
   SwissTable SIMD linear group scanning (`ctrl: [u8; 1024 + 16]`) with 4 overflow stash slots. An
   insert never shuffles existing keys between buckets, which keeps insert latency predictable and
   makes userspace copy-on-write snapshot cursors drastically simpler.
2. **Empty hash slots cost only 3 bytes instead of 42 bytes:** Because the 40-byte `RudisEntry`
   and 2-byte `last_access` live in a **dense `entries` arena** (with freed slots recycled in O(1)
   via a `holes: Vec<u64>` bitset), we can run the hash table at a comfortable **65–70% load
   factor** — where linear SIMD probing averages **~1.05 groups per lookup** (almost always a
   single 16-byte L1 cache read!) — while the 40-byte `entries` arena stays **~95% dense** without
   needing displacement!
3. **Cache-hot SIMD probing:** Checking 16 candidate slots reads 16 contiguous `u8` fingerprint
   bytes in one cache line and never touches a single 40-byte `RudisEntry` until a 7-bit H2 tag
   actually matches.
4. **Contiguous iteration for fork-less snapshots (`BGSAVE` / `FULLRESYNC` / `ASM`):** Walking live
   keys for a snapshot or `SCAN` iterates the dense `entries` vector linearly rather than chasing
   linked-list pointers (Valkey) or stepping over empty bucket slots. And after mass deletes, when
   two buddy segments drop to `<= MERGE_MAX_ITEMS` (`256` combined entries, far below the 7/8 split
   point so they never ping-pong), `shrink_step` merges them back into one segment automatically.

**The honest trade-off vs. Dragonfly:** Dragonfly's inline DashTable + LZF compression still edges
out Rudis on tiny 32 B keys (**87 B/key vs. Rudis's 94.1 B/key** on incompressible random bytes,
and more on highly compressible repeated text), whereas Rudis's decoupled arena gives faster
pipelined `GET`/`MGET` (+47% / +141% on 16 cores) and simpler fork-less snapshot iteration.

---

## Tracing a Single `GET` Through a `RawSegment`

Inside each `RawSegment`, Rudis separates hot probing metadata from the 40-byte key-value payload
into five parallel compact arrays:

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

### What Is a `RawSegment`?

If you are reading Rudis's storage code (`src/table.rs`) for the first time, **`RawSegment`** is the
single most important struct to understand. Think of `RudisFlatTable` as a two-level book:
- The **directory** (`Vec<Rc<RefCell<RawSegment>>>`, length $2^{\text{global\_depth}}$) is the
  table of contents. Multiple adjacent directory slots can point to the same `RawSegment` until that
  segment fills up.
- Each **`RawSegment`** is one self-contained, fixed-ceiling mini hash table holding up to ~896 live
  keys (backed by `1,024` SwissTable probe slots plus a small stash). Inside a `RawSegment`, probe
  metadata (`ctrl` + `slot_idx`, fixed-size arrays) is separated from the actual payload storage
  (`entries: Vec<RudisEntry>` and parallel `last_access: Vec<u16>`, which grow dynamically as keys
  arrive).
- When a `RawSegment` hits its load limit, Rudis allocates **one** new sibling `RawSegment`, bumps
  both segments' `local_depth` by 1, re-distributes only those ~896 keys by their next hash bit, and
  updates the directory pointers. The other 10,000 segments in the shard are never touched — which
  is why Rudis has zero stop-the-world rehashes, and also why even a tiny per-segment `Vec`
  over-allocation multiplies across thousands of segments (as we will see in Story 2 below).

Watch what happens when `GET "user:42"` arrives with its precomputed 64-bit hash `h`:

1. **Directory lookup (1 array load):** The top `global_depth` bits of `h` index `self.directory`,
   giving the owning `RawSegment`.
2. **16-way SIMD fingerprint probe (`probe_group_match_del_empty`, `src/table.rs:1796`):** The
   bottom 7 bits of `h` form a 1-byte H2 fingerprint `tag`, and the middle bits choose a starting
   16-slot group inside `ctrl`. Rudis compares `tag` against all 16 bytes of `ctrl[group..group+16]`
   simultaneously, producing a 16-bit `match_mask` and `empty_mask`. Only slots whose bit is set in
   `match_mask` are even inspected; if `empty_mask != 0`, probing terminates immediately — the key
   cannot exist.
3. **Indirection to the dense arena:** For each candidate bit in `match_mask`, Rudis reads
   `i = self.slot_idx[slot] as usize` (2 bytes) and compares `self.entries[i].key` against
   `"user:42"`. Because `entries` is packed densely (with freed positions recycled in O(1) via the
   `holes` bitset), empty hash slots waste only **3 bytes** (`ctrl` + `slot_idx`) instead of 42
   bytes!
4. **Access clock stamp:** On a hit, Rudis updates `self.last_access[i]` in place (2 bytes) and
   returns the value — often without touching a single heap pointer if both key and value are
   inline.

---

## Bit-Level Packing: Fitting Every Entry into 40 Bytes

Every byte inside `RudisEntry` is guarded by compile-time assertions (`src/table.rs:1426, 1661`,
`src/compact.rs:84, 496`). If a future refactor accidentally adds even one padding byte, the crate
refuses to compile:

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche optimization
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

### `CompactKey` (24 bytes): Inline Keys *and* Inline 40-Bit TTLs
In Redis and Valkey, setting a TTL on a key inserts a second entry into a separate `expires` hash
table — paying another bucket pointer, key pointer, and 8-byte timestamp. Rudis eliminates the
`expires` table entirely by embedding the deadline directly inside `CompactKey`:

- Keys up to **23 bytes** without a TTL live inline (`Inline23([u8; 23])` + 1-byte enum tag):
  **zero heap allocations, zero TTL overhead**.
- Keys up to **18 bytes with a TTL** use `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`. The 5-byte
  tail stores a 40-bit millisecond deadline (`pack_ttl_ms`, covering ~34.8 years at Redis's exact
  1 ms expiry precision). A key like `"session:9f82a1"` with `EX 3600` still takes **zero heap
  allocations**!
- Longer keys fall back to `Heap(Box<[u8]>)` or `HeapTtl(Box<[u8]>)`, where `HeapTtl` prefixes the
  8-byte nanosecond deadline onto the front of the same heap allocation so a single cache miss
  fetches both the key bytes and its expiry.

### `CompactStr` (16 bytes): Inline + SWAR 5/6/7-Bit Packing + Lazy `Bytes`
The 16-byte `RudisValue` wraps `CompactStr` (plus tagged handles for hashes, lists, sets, sorted
sets, streams, and NVMe `TieredPointer`s). For strings, `CompactStr` uses four tiers:

1. **Raw inline (≤15 bytes):** `Inline15([u8; 15])` — zero heap allocation for arbitrary binary
   bytes.
2. **Inline 6-bit and 5-bit ASCII packing (16–24 bytes):** Short ASCII values like UUID fragments,
   JSON tokens, or decimal strings pack at 5 or 6 bits per character (`Packed6A/B`, `Packed5A/B`),
   fitting up to **24 bytes** directly inside the 16-byte stack handle with zero heap allocation!
3. **SWAR 7-bit heap packing (`HeapPacked`):** For longer ASCII strings (`25..SHARE_MIN`),
   `pack7_u64` squeezes 8 ASCII bytes into 7 bytes using three branchless shifts and masks.
   Crucially, `heap_pack_pays` checks `alloc_class(packed_len(n)) < alloc_class(n)` first — Rudis
   only pays the tiny unpack CPU cost when 7-bit packing actually drops the allocation into a
   **smaller jemalloc size class** (for example, packing 40 B → 35 B wouldn't save a jemalloc bin
   since both land in 48 B, whereas packing 36 B → 32 B drops from 48 B to 32 B and saves 16 bytes
   per key!).
4. **Lazy `Shared(Box<Bytes>)`:** Values `>= SHARE_MIN` are reference-counted so `GET` and
   replication never copy megabyte payloads.

### One 2-Byte Clock for Both LRU and LFU (`src/table.rs:1821-1860`)
Each live entry pays only **2 bytes** (`u16`) in `last_access` (Valkey pays 24 bits). Under LRU
policies, those 16 bits hold coarse seconds (`lru_now().wrapping_sub(last)`, exact up to ~18.2
hours). When a `*-lfu` policy is enabled (`LFU_ACTIVE = true`), the exact same 2 bytes switch to
Redis's split layout: the high byte stores the last decrement minute (`mod 256`), and the low byte
holds the logarithmic access counter (initialized to `LFU_INIT_VAL = 5` and decayed identically to
Redis's `LFUDecrAndReturn`). Switching policies adds **zero bytes**.

---

## Memory Benchmarks: Why Rudis Beats Valkey by 15% at 1 KiB (and Trails by 5 B at 32 B)

We measure memory honestly with `scripts/benchmark_memory.py` on 8 threads using **random,
incompressible binary bytes** (never `DEBUG POPULATE`, which repeats a single byte and lets
Dragonfly's LZF compression distort the table):

| Dataset | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **10,000,000 keys × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **1,000,000 keys × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

The two rows tell a fascinating allocator story.

At **1 KiB**, Rudis beats Valkey by **204 bytes per key (−15.2%)** and comes within 2.3% of
Dragonfly. Why? In Valkey, a 1,024-byte string is wrapped in an `sds` header (5–9 bytes) plus a
null terminator plus a `robj` struct. Those few extra bytes push the allocation from `1,024 B` to
`~1,034 B` — forcing jemalloc to round it up to the **1,280-byte size class**, wasting 246 bytes on
every single key! Rudis stores the 1,024 bytes as an exact `Box<[u8]>` with no prefix header or
null byte, landing cleanly inside jemalloc's 1,024-byte bin.

At **32 B random binary values**, the exact byte budget for Rudis's `94.1 B/key` RSS
(`85.3 B/key` `used_memory`) breaks down cleanly: `40 B` (`RudisEntry`) + `2 B` (`last_access`) +
`~4.5 B` (`ctrl` + `slot_idx` at ~65–70% load) + `~2.5 B` (arena slack) + `32 B` (`Box<[u8]>`
in jemalloc's 32 B bin) + `~13 B` (directory, segment headers, and jemalloc page metadata). That is
~5 bytes more than Valkey, while filling 10 million keys in **3.7–4.9 seconds vs. Valkey's 14.3
seconds**.

---

## Two War Stories from Production Testing

### Story 1: The 30% `unit/lazyfree` CI Flake That Was Really a 3.5 MiB/Entry Leak

- **Background:** Redis's official `unit/lazyfree` TCL test verifies that deleting a large collection
  with `UNLINK` genuinely returns memory to the OS. The test builds a 100,000-element set with a
  single massive `SADD` command, runs `UNLINK`, and asserts that process RSS drops substantially.
- **Problem:** For weeks, `unit/lazyfree` failed ~30% of the time in CI. It was tempting to dismiss
  it as jemalloc decay timing noise, but dumping allocator stats right after `UNLINK` showed
  something bizarre: the 100,000-element set *had* been freed, yet **3.5 MiB remained permanently
  pinned inside the server**. Tracing the allocation site led straight to `src/slowlog.rs`: the
  100,000-argument `SADD` was slow enough to trigger the slowlog, and our slowlog recorder cloned
  all 100,000 arguments into a `Vec<Bytes>` before calling `argv.truncate(31)` — **without calling
  `shrink_to_fit()`**. That left a 3.5 MiB backing array trapped inside every slowlog entry until 128
  newer slow commands evicted it!
- **Fix:** Truncated `argv` *before* cloning (`2819ba4`), flushed jemalloc's thread-local cache
  (`thread.tcache.flush`) after lazyfree `UNLINK`/`FLUSH` (`df147da`), and tuned jemalloc decay
  (`dirty_decay_ms=1000, muzzy_decay_ms=0`, `d6eb604`).
- **Outcome:** `unit/lazyfree` flipped from 30% flaky to **100% green**, and the same jemalloc decay
  tuning cut 10M-key steady-state RSS by ~10%.

### Story 2: Eliminating 150+ MiB of `Vec` Doubling Spikes After `RawSegment` Splits (`5326374`)

- **Background:** Because `RudisFlatTable` stores 10 million keys across ~15,000 independent
  `RawSegment`s, every `RawSegment`'s dynamic `entries: Vec<RudisEntry>` (40 B/slot) and
  `last_access: Vec<u16>` (2 B/slot) vectors are multiplied 15,000×. During bulk-load profiling, we
  noticed peak RSS surging far above steady-state `used_memory`.
- **Problem:** Auditing `RawSegment::insert_at` exposed an expensive Rust `Vec` default. When a
  `RawSegment` split at ~896 live keys into two ~448-key children, each child called
  `reserve_entries_exact(448)`. On the **very next** insert into that child, `self.entries.push(entry)`
  hit `len == capacity == 448` and Rust's `Vec` **doubled** capacity straight from `448 → 896` —
  instantly allocating 448 empty 40-byte slots (**~18 KiB wasted per segment**, or **>150 MiB** of
  unused RAM across 10M keys!).
- **Fix:** Replaced `Vec`'s 2× doubling with bounded **64-entry `reserve_exact` step growth**
  (~2.5 KiB per step, capped at `SEG_CAP + STASH_CAP`) for both `entries` and `last_access`, and
  tightened `trim_step`'s idle compaction threshold from 12.5% to 6.25%.
- **Outcome:** Bulk-load doubling spikes disappeared completely, settled 10M × 32 B RSS dropped to
  **94.1 B/key** (`used_memory` **85.3 B/key**), and 10M-key fill time stayed at **4.9 s** with zero
  throughput regression.

---

## Takeaways

Winning on memory is a game of respecting allocator size classes and refusing to trust "flaky"
memory tests. Extendible hashing eliminates stop-the-world rehashes, embedding 40-bit TTLs in
`CompactKey` eliminates the `expires` dictionary, and exact `Box<[u8]>` sizing beats Valkey by 15%
on 1 KiB payloads.

In [Part 3](03-forkless-persistence-and-3x-full-sync.md), we move from RAM to the wire and disk:
how Rudis produces point-in-time RDB snapshots with zero `fork()` calls, how we sped up full sync
by **3.14×** (to 594 MB/s), and why a naive in-memory `Vec<u8>` diskless buffer lost to disk by
35% until we replaced it with Linux `memfd_create`.

---

# Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`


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
series, we trace a `SIGKILL` master failover millisecond by millisecond inside `src/cluster.rs`,
walk through how minority-partition `CLUSTERDOWN` fencing prevents split-brain writes, examine how
stepped copy-on-write snapshots cut Atomic Slot Migration `PING` stalls from **2.4 s to <0.5 s**,
and share three real production bugs caught by `redis-py 8` and live `kind` Kubernetes testing.

---

## Zero-Sentinel 1M+2R High Availability (`src/cluster.rs`)

Start three Rudis nodes with `--cluster-enabled yes --cluster-replica-votes yes`, assign slots
`0..16383` to node 0, and point nodes 1 and 2 at node 0 with `CLUSTER REPLICATE` (or run
`scripts/setup_ha.sh`). No Sentinel process is running anywhere — yet the three nodes form a
self-healing, Sentinel-API-compatible HA group.

The entire mechanism hinges on one tiny predicate (`ClusterHub::replicas_vote`, `src/cluster.rs:4385`):

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

When `cluster-replica-votes` is enabled **and fewer than 3 masters serve slots** (such as 1M+2R),
every node in the group — master and replicas alike — becomes a voter, giving a majority quorum of
`3 / 2 + 1 = 2`. The moment you scale out to a standard 3+ master sharded cluster, `masters_serving`
reaches 3, `replicas_vote` automatically switches off, and Rudis follows standard Redis Cluster
master-only voting with zero configuration changes!

### Millisecond-by-Millisecond: What Happens When `n0` Takes a `SIGKILL`

Let's follow an actual failover from our chaos test (`scripts/soak_ha.py`, with
`cluster-node-timeout 2000` and continuous `WAIT 1` committed writes):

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
A `SIGKILL` is the easy failure mode; a **network partition** that isolates `n0` while keeping it
alive is how databases lose writes. Rudis enforces Redis's minority rule (`src/cluster.rs:4746`):
whenever a slot-serving master sees `reachable_voters < total_voters / 2 + 1` (for 1M+2R, `1 < 2`),
it immediately sets `cluster_down = true`. From that moment on, `n0` rejects all data writes with
`-CLUSTERDOWN` and flips `/readyz/master` to `503` so load balancers stop routing traffic to it.
When the partition heals, `n0` stays fenced for `rejoin_delay = node_timeout.clamp(500, 5000)` ms
so it has time to hear `n1`'s higher epoch and demote itself before accepting any command.

Here is an actual 3-round chaos run from `scripts/soak_ha.py`:

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## Stepped Copy-on-Write Atomic Slot Migration (ASM)

For multi-shard Redis Cluster, Redis 8.4 introduced `CLUSTER MIGRATION IMPORT/CANCEL/STATUS` to
move entire slot ranges atomically: the source sends a point-in-time snapshot of the slots,
streams incremental writes while the destination imports, briefly pauses writes for handoff, and
flips slot ownership cleanly.

Because Rudis doesn't `fork()`, our first ASM implementation serialized every key in the migrating
slot range in one synchronous pass. On 100,000 × 1 KB keys, that stalled `PING` on the source shard
for **2.4 seconds** (~5 seconds per GB of migrated keys) — completely unacceptable for live
resharding.

We rewrote ASM to reuse the same stepped userspace copy-on-write snapshot engine from Part 3:
- Each shard walks its migrating slots in **~1 ms steps** interleaved with normal client commands.
- Backpressure caps the snapshot buffer at **64 MiB** ahead of what the destination has consumed,
  so a slow destination can never OOM the source.
- Any client write to a not-yet-dumped key dumps its pre-image first, while the new write streams
  in order to the destination's sync buffer.

On the same 100k × 1 KB migration benchmark, the source's slowest `PING` dropped from **2.4 seconds
to under 0.5 seconds** (even in a debug build!), while concurrent `INCR`s landed exactly once with
zero loss or duplication.

---

## Three Production Bugs Caught by Real SDKs & `kind`

Testing HA with unit tests alone is never enough. Three real production bugs only surfaced when we
pointed external client SDKs, power-loss audits, and live Kubernetes clusters at Rudis:

### Bug 1: `redis-py 8.1` RESP3 Sentinel Crash (`a0dc8f8`)

- **Background:** Rudis implements Redis Sentinel's discovery commands (`SENTINEL MASTERS`,
  `SENTINEL REPLICAS`, `SENTINEL GET-MASTER-ADDR-BY-NAME`) natively inside the server so existing
  Sentinel clients work without separate Sentinel daemons.
- **Problem:** On the very first run of our 7-SDK compatibility matrix's Sentinel scenario,
  `redis-py 8.1` crashed with `AttributeError: 'list' object has no attribute 'items'`. Unlike
  older RESP2 clients, `redis-py 8` negotiates RESP3 (`HELLO 3`) by default and expects each
  Sentinel metadata record as a RESP3 `%N` map — whereas Rudis's handler always emitted RESP2
  `*2N` flat arrays regardless of the connection's protocol version.
- **Fix:** Checked `CURRENT_CLIENT_RESP3` inside `write_kv_map` so Sentinel discovery replies emit
  RESP3 `%N` maps on RESP3 connections and `*2N` arrays on RESP2 connections (a 6-line fix).
- **Outcome:** `redis-py 8.1` and every other RESP3/RESP2 Sentinel client passed all 13 scenarios
  in our compatibility matrix cleanly.

### Bug 2: `nodes.conf` Power-Loss 0-Byte Truncation Risk (`src/cluster.rs:997`)

- **Background:** In Redis Cluster and Rudis HA, `nodes.conf` stores the node's durable cluster
  identity: `currentEpoch`, `configEpoch`, node IDs, replica relationships, and owned slot bitmaps.
  Losing `nodes.conf` on reboot causes a node to rejoin with epoch 0 and forgotten topology.
- **Problem:** During our pre-launch durability audit, we noticed `nodes.conf` was written via
  `std::fs::write(&tmp)` followed immediately by `std::fs::rename(&tmp, &path)` — without calling
  `file.sync_all()` on the temporary file or `fsync`ing the parent directory. On ext4/xfs with
  delayed allocation, a sudden power cut right after `rename` can leave a 0-byte `nodes.conf` on
  disk.
- **Fix:** Replaced the plain write with `aof.rs`'s crash-safe pattern: write temp file →
  `file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`.
- **Outcome:** Cluster topology state now has the exact same crash-consistency guarantee as RDB and
  AOF persistence.

### Bug 3: Docker `-p 9121:9121` Health Probe Rejection (`8fa36c5`)

- **Background:** Rudis exposes `/healthz`, `/readyz`, `/readyz/master`, and Prometheus `/metrics`
  on port `9121` so Docker and Kubernetes can route traffic to the active master.
- **Problem:** The very first time our release pipeline ran a live `docker run -p 6379:6379 -p
  9121:9121` smoke test (`smoke-e2e` in `.github/workflows/release.yml`), `curl
  http://127.0.0.1:9121/healthz` failed immediately with exit code 56 (*Connection reset by peer*).
  `Dockerfile:67`'s default `CMD` had `--metrics-bind 127.0.0.1` instead of `0.0.0.0`, causing the
  container's HTTP listener to reject every host-forwarded connection!
- **Fix:** Changed `Dockerfile:67`'s default `--metrics-bind` from `127.0.0.1` to `0.0.0.0`.
- **Outcome:** Both the live `docker run` check and our 3-Pod `kind` Kubernetes `mode=ha`
  `kubectl delete pod --grace-period=0 --force` failover smoke test passed end-to-end before a
  single external user ever pulled `v0.1.0`.

---

## Takeaways

High availability doesn't have to require a separate Sentinel fleet. By letting replicas vote when
fewer than 3 masters serve slots, speaking the Sentinel discovery protocol natively, and exposing
role-aware `/readyz/master` HTTP probes, a 3-node Rudis deployment gives you ~3.4 s automatic
failover with zero extra processes and zero lost `WAIT 1` writes.

In [Part 5](05-nvme-tiering-and-ai-workloads.md), we go beyond RAM: how Rudis spills cold values to
NVMe over `io_uring` without 4 KB write amplification or RAM thrashing, how it serves 1–4 MiB vLLM
KV-cache blocks at 5.26 GB/s, and how multi-shard HNSW semantic caching hits 0.71 ms p50 latency.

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
directly into the same thread-per-core engine. This fifth part opens up `src/tiering.rs` and
`src/search.rs` to show how Rudis spills cold values to NVMe without 4 KiB write amplification or
RAM thrashing, how it tracks global `maxmemory` across 16 cores with zero locking, and how it
performs on real vLLM KV-cache and semantic-cache benchmarks.

---

## Per-Shard NVMe Tiered Storage (`src/tiering.rs`)

When Rudis starts with `--maxmemory` and `--tier-path /mnt/nvme/rudis`, each shard opens its own
private NVMe backing file and owns an independent `TierManager`. Just like the RAM path, there is
no shared disk queue and no cross-core lock anywhere on the NVMe path.

### Solving 4 KiB Write Amplification with `SmallBins`
High-performance NVMe tiering requires `O_DIRECT` I/O (bypassing the OS page cache so cold values
don't silently double-consume RAM as page cache!). The catch with `O_DIRECT` is that every read and
write must be aligned to `PAGE_SIZE = 4096` bytes. If you spill a 400-byte cold value into its own
4 KiB disk block, you throw away 90% of your SSD capacity and write bandwidth.

Rudis splits cold records at `SMALL_VALUE_LIMIT = 2048` (`src/tiering.rs:20`):
- **Small cold values (`<= 2 KiB`):** packed together into 4 KiB **`SmallBins`** pages (framed with
  the 4-byte `TIER` magic header) and flushed in batches, keeping SSD space utilization high and
  amortizing IOPS.
- **Large cold values (`> 2 KiB`, such as 1–4 MiB KV-cache blocks):** written directly as aligned
  multi-page extents with zero extra packing copy.

When a value is spilled to NVMe, the key stays in RAM inside `RudisFlatTable` and its 16-byte
`RudisValue` swaps from `CompactStr` to a compact `TieredPointer` (file offset + byte length).
Because keys stay in RAM, `EXISTS`, `TTL`, `EXPIRE`, and `SCAN` remain pure RAM operations; only a
value read (`GET`) touches NVMe asynchronously over `io_uring`, without stalling other connections
on the same core. `DEL`/`UNLINK` reclaims dead slab bytes for background GC, and `BGSAVE`
transparently hydrates tiered values into standard RDB records so backups stay 100% portable.

### Two-Watermark Hysteresis: Stopping RAM Thrashing Dead in Its Tracks
A classic trap in naive tiered stores is **promotion thrashing**. Suppose `maxmemory` is 64 GiB and
RAM is sitting at 99% full. A client reads a cold key from NVMe, the server promotes it back into
RAM, which pushes RAM over 100% and immediately forces *another* key to spill to NVMe — turning
every read into a read + write storm.

Rudis prevents thrashing with two distinct watermarks (`src/tiering.rs:47-48`):
1. **`offload_threshold_pct` (default `60%`):** Once RAM passes 60% of `maxmemory`, background
   cooling begins spilling cold values to NVMe and decommitting their RAM pages proactively.
2. **`upload_threshold_pct` (default `80%`):** Once RAM exceeds 80% of `maxmemory`, cold `GET`s
   automatically switch to **streaming reads** (`streaming_reads`) — reading the value from NVMe
   and streaming it straight to the client socket **without re-promoting it into RAM**. Hot keys
   stay hot, cold scans never evict your working set, and SSD write amplification stays flat.

### Lock-Free Global `maxmemory` Across 16 Cores (`CachePadded<ShardRealMem>`)
In a shared-nothing engine, `maxmemory` is a *global* server limit, yet checking memory on every
`SET` cannot afford 7–15 cross-core RPCs. Even trickier: because ingress core 0 allocates a
request's `Bytes` buffer and owning core 5 frees it, individual shards can have *negative* net
allocator deltas!

Rudis solves this with a cache-line-padded array of per-shard atomic counters (`src/tiering.rs:61-94`):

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

Each shard updates its own `CachePadded<ShardRealMem>` slot (64-byte aligned, zero false sharing)
after write batches and cron ticks. Summing `net - slack` across `N` cache lines plus
`unattributed` (recalibrated every 100 ms against jemalloc's process-wide `stats.allocated`) minus
`aof_buffer_bytes` (like Redis, AOF buffers don't trigger eviction) gives every shard an **O(1),
lock-free, drift-free** view of global memory — and ensures that evicting a key immediately frees
headroom even before jemalloc returns dirty pages to the OS.

---

## vLLM / LMCache KV-Cache Offloading in Practice

LMCache offloads prefix KV-cache blocks (typically 1–4 MiB per chunk) over standard Redis
`SET`/`GET` so multiple vLLM workers can share prefilled prompt states instead of recomputing
attention.

Two Rudis properties make it a natural fit for this workload:
1. **Zero-copy large values (`CompactStr::Shared(Box<Bytes>)`):** Values `>= SHARE_MIN` are
   reference-counted rather than cloned on `GET`, `BGSAVE`, or replication.
2. **Thread-per-core bandwidth scaling:** On 4 MiB `SET`s, Rudis reaches **5.26 GB/s** vs. Valkey's
   **5.03 GB/s (1.05×)**. Even from our zero-dependency single-process Python benchmark
   (`examples/lmcache_bench/kv_cache_bench.py`, 8 client threads, 1 MiB KV blocks), Rudis sustains
   **2.77 GB/s `SET` (p50 = 1.80 ms)** and **2.31 GB/s `GET` (p50 = 2.39 ms)**.

For production L2 (RAM) + L3 (NVMe) capacity sizing, Kubernetes HA, and zero-downtime `SIGHUP` TLS
certificate rotation (`3631ea2`), see [`docs/vllm-kv-cache.md`](../vllm-kv-cache.md).

---

## Multi-Shard HNSW Vector Search & LLM Semantic Caching (`src/search.rs`)

Enabled via `--enable-experimental-commands yes`, Rudis includes `FT.CREATE`, `FT.SEARCH`, HNSW
vector indexing (`FLOAT32`, `COSINE` / `L2` / `IP`), `TAG` pre-filtering, and hybrid BM25 + KNN
Reciprocal Rank Fusion (`RRF`).

Keeping with the shared-nothing architecture, each shard maintains its own HNSW graph over its
local keys (`Hash` / `JSON`). Index inserts on `HSET` stay completely lock-free on the owning
shard. When a client runs a filtered semantic lookup such as:

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

the coordinating shard fans the query out across all shards in parallel, each shard runs
pre-filtered HNSW over its local graph, and the coordinator merges the per-shard top-`k` heaps.
Running our zero-dependency example (`examples/semantic_cache/semantic_cache.py`, 503 indexed
64-dim vectors across 4 shards) delivers **p50 = 0.71 ms** and **p99 = 1.77 ms** end-to-end.

---

## Hardening Against Multi-Tenant OOMs & Lua Sandbox Escapes

Before and right after tagging `v0.1.0`, our production security and fuzzing audits closed four
real-world multi-tenant vectors:

### Bug 1: Unbounded Global `SCRIPT_CACHE` Memory Growth (`74ff0d9`)

- **Background:** Rudis caches `EVAL` script source strings by SHA-1 in a process-wide
  `SCRIPT_CACHE` so subsequent `EVALSHA` calls avoid resending source code.
- **Problem:** Applications that accidentally interpolate dynamic IDs into `EVAL` source text
  (instead of passing them in `ARGV`) generated millions of unique SHA-1s, growing `SCRIPT_CACHE`
  without bound until the server OOM'd.
- **Fix:** Bounded `SCRIPT_CACHE` with FIFO eviction at **10,000 entries / 64 MiB**.
- **Outcome:** Pathological dynamic-`EVAL` traffic stays strictly capped under 64 MiB while hot
  `EVALSHA` scripts remain cached.

### Bug 2: Runaway Lua Heap Allocation & Sandbox Escape (`src/scripting.rs`)

- **Background:** `EVAL` and `FCALL` run embedded Lua 5.4 via `mlua`. Earlier builds initialized
  VMs with `Lua::new()` (`StdLib::ALL_SAFE`) and only stripped `dofile`, `loadfile`, `print`, and
  `os.*` (except `os.clock`).
- **Problem:** Two gaps existed: (1) `lua-time-limit` alone cannot stop a script that concatenates
  gigabytes of strings inside 200 ms before the timeout fires; and (2) `mlua`'s `StdLib::ALL_SAFE`
  still exposed `io` (`io.open`/`io.popen`), `package` (`package.loadlib`/`require`), and raw
  binary `load()` (allowing precompiled Lua 5.4 bytecode).
- **Fix:** Switched VM creation to `new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8
  | MATH | COROUTINE | OS)` so `IO`, `PACKAGE`, and `DEBUG` are never loaded into the C Lua state,
  wrapped `load` to enforce text-only `"t"` mode, and set a hard 256 MiB `set_memory_limit` cap.
- **Outcome:** Runaway scripts return a clean Lua OOM error instead of triggering the Linux OOM
  killer, and `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` verifies that `io`,
  `package`, `require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are all blocked in
  both `EVAL` and `FCALL`.

### Bug 3: `FT.SEARCH KNN 9223372036854775807` Fuzz-Discovered OOM (`e2e_commands.rs`)

- **Background:** `FT.SEARCH` parses `[KNN <K> @vec $param]` and pre-allocates a top-`K` result
  heap before scanning the HNSW graph.
- **Problem:** Fuzzing sent `KNN 9223372036854775807` (`i64::MAX`), causing the parser to attempt
  an unbounded heap allocation and crash the process.
- **Fix:** Strictly capped `K` at parse time before any allocation occurs.
- **Outcome:** Malformed or adversarial `KNN` queries are rejected immediately with a clean RESP
  error and zero excess allocation.

---

## Takeaways

Shared-nothing doesn't stop at DRAM. Extending the same per-shard isolation down to `io_uring` NVMe
files (with `SmallBins` packing, 60%/80% hysteresis watermarks, and cache-padded global memory
accounting) and up to multi-shard HNSW graphs lets one Rudis cluster serve classic caching, 1–4 MiB
vLLM KV-cache offloading, and sub-millisecond semantic caching side by side.

In [Part 6](06-testing-and-engineering-discipline.md), we pull back the curtain on the 5-layer
verification pyramid that keeps all of this trustworthy: 89 official Redis TCL suites, 7 SDKs,
24/7 chaos soak, 16-minute parallel CI, and 6-minute native multi-arch releases.

---

# Part 6: Testing a Database Like It Owes You Money


Any in-memory database can produce a flattering 5-second `memtier_benchmark` screenshot. The hard
part of database engineering is earning the right to be trusted at 3 AM: proving that a `kill -9`
never loses an acknowledged write, that a replica never silently diverges after an atomic slot
migration, that an adversarial RESP packet cannot panic a shard, and that a performance refactor
didn't quietly regress `GET` latency by 8%.

In this sixth part of the series, we walk through the **5-layer verification pyramid** that gates
every commit to Rudis's `main` branch, how we cut full local CI from **85 minutes to ~16–20
minutes** using Linux network and PID namespaces, and how moving GitHub Actions from QEMU emulation
to native ARM64 runners cut multi-arch releases — including live `docker run` and `kind` Kubernetes
failover smoke tests — from **87 minutes to 6 minutes**.

---

## The 5-Layer Verification Pyramid

No single test layer catches every class of database bug. Unit tests miss protocol framing;
protocol tests miss long-running races; chaos soaks miss subtle performance regressions. Rudis
stacks five complementary layers:

| Layer | What Runs | Bugs It Actually Caught |
|---|---|---|
| **1. Rust Unit, E2E & Miri** | 811 unit tests + cross-thread & e2e suites on both `io_uring` and `epoll` + Miri on `compact.rs`/`smallhash.rs` | UB in `unsafe` code, `io_uring` vs. `epoll` edge cases, allocator/lifecycle regressions |
| **2. 89 Unmodified Redis/Valkey TCL Suites** | Data types, Lua, functions, ACLs, eviction, `WAITAOF`, RDB/AOF, `PSYNC2`, Cluster failover, ASM (`scripts/ci_local.sh`) | 3.5 MiB `slowlog` leak (`unit/lazyfree`), `SELECTDB` leaking into ASM streams, 1 ms deadline skew |
| **3. 7-SDK Compatibility Matrix** | `redis-py 8.1`, `go-redis v9.23`, `ioredis 5.6`, `node-redis 5.5`, `valkey-glide 1.3`, `jedis 5.2`, `lettuce 6.5` × 13 scenarios | `redis-py 8` RESP3 `%N` Sentinel map crash, `slave_for` `READONLY` behavior |
| **4. 24/7 Chaos Soak & Fuzzing** | 6-node cluster soak (`soak_cluster.py`) + 1M+2R HA chaos (`soak_ha.py`) + parser fuzzing (`RESP`, `RESTORE`, RDB/AOF, cluster bus) | Failover races, `KNN 2^63` OOM parser bug, replica divergence checks via `DEBUG DIGEST` |
| **5. Automated `memtier` A/B Gate** | `scripts/check_perf_regression.py` compares candidate vs. `origin/main` in interleaved rounds before promotion | Accidental hot-path heap allocations, lock contention, `Vec` doubling slowdowns |

### The `scripts/tcl_skips/` Discipline
Borrowing Redis's own TCL suite is only honest if you refuse to cheat when tests fail. Every
skipped test in Rudis lives in `scripts/tcl_skips/` with a written comment directly above it
explaining the **architectural** reason it does not apply — for example, tests that kill a forked
`BGSAVE` child process (Rudis has no `fork()`), or tests for unreleased Redis types (`ARSET`). If
a test fails because Rudis's behavior is wrong, it is never skipped; it stays red until fixed.

### Real Clients Catch Real Wire Bugs
TCL tests speak RESP2 through Redis's custom TCL client. Real applications speak RESP3 through
opinionated SDKs. Maintaining `scripts/client_compat/run.py` across **7 mainstream SDKs**
(Python, Go, Node.js, Java, and Valkey's official Rust-backed `valkey-glide`) has repeatedly paid
for itself. The day we added built-in Sentinel HA to the matrix, `redis-py 8.1` immediately blew
up because it negotiates RESP3 by default and expects `SENTINEL` discovery entries as RESP3 `%N`
maps rather than RESP2 `*2N` arrays. Fixing that took 6 lines — and saved every future Python user
from hitting it on day one.

---

## Cutting Local CI from 85 Minutes to ~16–20 Minutes

A test suite that takes 85 minutes gets bypassed. Earlier in Rudis's life, running the full build,
Rust e2e suites, coverage report, and all 89 Redis TCL suites serially took nearly an hour and a
half.

We cut `scripts/ci_local.sh --full` down to **16–20 minutes** through three changes:

1. **Build once, fan out five parallel lanes:** `ci_local.sh` compiles the release binary, release
   test binaries, and coverage build up front, then launches 5 concurrent lanes: `release` (io_uring
   unit + cross-thread + e2e), `coverage` (debug legacy-driver + coverage report), `tcl-core`,
   `tcl-repl`, and `tcl-persist-cluster`.
2. **Isolate each lane in Linux network + PID namespaces pinned to disjoint cores:** Running five
   Redis test suites in parallel on one host used to be a nightmare of TCP port collisions and
   `pkill` killing sibling lanes' servers. Wrapping each TCL lane in its own Linux `unshare --net
   --pid --fork` namespace on disjoint CPU cores eliminated cross-lane interference completely —
   while surfacing real timing bugs (like a 1 ms deadline rounding skew) that single-threaded runs
   had masked.
3. **Staging-to-Main promotion (`scripts/ci_nightly.sh`):** Developers never push straight to
   `origin/main`. Every commit passes `--pre-push` (per-commit fmt, clippy, and 811 unit tests) and
   lands on `origin/staging`. `scripts/ci_nightly.sh` runs all 5 full CI lanes *plus* the automated
   `memtier` A/B against `origin/main`; only on a 100% pass does `origin/main` fast-forward.

---

## Cutting Multi-Arch Releases from 87 Minutes to 6 Minutes (with Live `kind` Verification)

When we first added multi-arch (`linux/amd64` + `linux/arm64`) GHCR Docker publishing to
`.github/workflows/release.yml`, it used QEMU user-mode emulation to compile Rust for `arm64` on
an `x86_64` runner. It worked — and took **1 hour 26 minutes and 49 seconds**.

Switching `release.yml` to **native GitHub runners** (`ubuntu-22.04` for `x86_64-linux-gnu` and
`ubuntu-24.04-arm` for `aarch64-linux-gnu`) turned that 87-minute marathon into a **6 minute 32
second** pipeline:

1. **`build` (parallel, ~4m20s):** Compiles fat-LTO release binaries natively on x86_64 and ARM64
   and packages `.tar.gz` + `.sha256` assets.
2. **`release` (12s):** Extracts the version's section from `CHANGELOG.md` and publishes the GitHub
   Release.
3. **`docker-build` + `docker-merge` (~45s cached) & `helm` (11s):** Builds `linux/amd64` and
   `linux/arm64` images natively, merges them into a unified OCI multi-arch index on `ghcr.io`
   via `docker buildx imagetools create`, and pushes the OCI Helm chart to
   `oci://ghcr.io/warrenzhu25/charts/rudis`.
4. **`smoke-e2e` (1m03s):** Runs the *exact* commands from our `README.md` on a fresh runner:
   - Pulls `ghcr.io/warrenzhu25/rudis:v0.1.0`, runs `docker run -p 6379:6379 -p 9121:9121`, verifies
     non-root UID `1000`, `SET`/`GET` on 6379, and HTTP 200 on `/healthz`, `/readyz`, and `/metrics`.
   - Spins up a **`kind` Kubernetes cluster**, runs `helm install` from our published OCI chart in
     both `standalone` mode and **3-Pod `mode=ha`** (force-deleting `rudis-ha-0` with
     `kubectl delete pod --grace-period=0 --force` and asserting automatic promotion, `/readyz/master`
     flip, and zero lost `WAIT 1` writes).

That `smoke-e2e` job paid for itself on its very first run by catching `Dockerfile`'s
`--metrics-bind 127.0.0.1` bug before anyone outside the repo ever pulled the image.

---

## Takeaways

Testing is not a phase you bolt on after the engine works — it *is* the product. Running Redis's
own 89 TCL suites, 7 real SDKs, 24/7 chaos soak, `memtier` A/B gates, and live `docker run` +
`kind` failover smoke tests turns every refactor from a gamble into a routine check.

Ready to contribute your first PR? Head to [Part 7: Contributor's Map — Codebase Layout, Adding a
Command End-to-End, and Invariants](07-contributing-guide-and-codebase-map.md).

---

# Part 7: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants


Parts 1–6 explain *why* Rudis is built the way it is. This final guide is practical: if you want
to fix a bug, implement a missing Redis command (like Issue #1 `CONFIG GET` or Issue #2 `CLUSTER
MYSHARDID`), or optimize a hot path, here is the exact mental model, file map, command-wiring
walkthrough, and set of invariants you need to land a clean first PR.

---

## Finding Your Way Around `src/`

Rudis's request path flows cleanly from network bytes down to a shard's local table and back.
Keeping this vertical map in mind makes it easy to locate any feature in seconds:

| Module(s) | Responsibility | Typical PRs |
|---|---|---|
| `src/main.rs`, `src/server.rs` | CLI parsing, shard thread pinning, `io_uring`/epoll boot, cron ticks, `SIGHUP` TLS reload | New startup flag or background maintenance task |
| `src/config.rs`, `src/connection/config.rs` | `rudis.conf` parsing, `CONFIG GET/SET/REWRITE`, `CONFIG_SET_DIRECTIVES` | Adding or fixing a config knob (e.g. Issue #1) |
| `src/resp.rs` | Zero-copy RESP2/RESP3/Memcached parser & `enum Command` | Adding a command variant or parsing new flags |
| `src/connection/client_loop.rs`, `squash.rs`, `resp_write.rs` | Socket read/write loop, pipeline squashing (`remote_batches`), RESP2/RESP3 reply encoding | Batching fast paths, RESP3 framing, client limits |
| `src/router.rs` | Key hashing (`target_shard_and_hash`), cross-shard mesh (`execute_remote*`), `XShardWriteGuard` seqlock | Multi-key or cross-shard orchestration |
| `src/shard.rs` | Per-shard actor loop (`ShardMessage`), 64-byte `CompactResp`, command dispatch | Wiring a `Command` into shard execution |
| `src/table.rs`, `src/compact.rs`, `src/packedset.rs`, `src/zindex.rs` | `RudisFlatTable` (DashTable), `CompactKey` (24 B), `CompactStr` (16 B), data types, LRU/LFU | Data-structure commands, TTLs, memory layout (Issue #5) |
| `src/aof.rs`, `src/aof/encode.rs`, `src/redis_rdb.rs` | RDB v11 save/load, AOF persistence, deterministic mutation encoding (`command_to_resp`) | Any new mutating command or RDB/AOF change |
| `src/replication.rs` | `PSYNC2`, parallel full sync, dual-channel replication, `RdbSpool` (`memfd_create`), `WAIT`/`WAITAOF` | Replication protocol or failover sync (Issue #4) |
| `src/cluster.rs` | Gossip, `CLUSTER *`, `MOVED`/`ASK`, ASM (`CLUSTER MIGRATION`), built-in Sentinel HA | Cluster commands & HA (Issues #2, #3) |
| `src/scripting.rs`, `src/acl.rs`, `src/telemetry.rs` | Lua 5.4 VM & Functions, ACL rules, `/metrics` & `/healthz`/`/readyz` probes | Scripting, security, HTTP observability |
| `src/tiering.rs`, `src/search.rs` | Per-shard NVMe tiering (`TierManager`), multi-shard HNSW vector search (`FT.*`) | Tiered storage or AI/vector features |

---

## Walkthrough: Adding a Redis Command End-to-End

To make this concrete, imagine you are adding either a cluster subcommand (`CLUSTER MYSHARDID`) or
a new key-level mutating command. Every command passes through the same six touchpoints:

**Step 1 — Parse the wire command (`src/resp.rs`).** Add a variant to `enum Command` (or extend an
existing subcommand enum) and parse it in `parse_command`. Always validate arity and argument types
up front using Redis's standard error wording (`ERR wrong number of arguments for '<cmd>' command`),
because official TCL suites assert exact error prefixes.

**Step 2 — Register metadata and ACL categories (`src/command_table.rs`, `src/acl.rs`).** Declare
the command's arity, flags (`readonly`, `write`, `fast`, `noscript`), key-spec positions, and ACL
categories (`@read`, `@write`, `@keyspace`, `@admin`, etc.). This automatically keeps `COMMAND`,
`COMMAND INFO`, `COMMAND DOCS`, and ACL user restrictions in sync.

**Step 3 — Route and execute (`src/connection/`, `src/router.rs`, `src/shard.rs`, `src/table.rs`).**
- For a **single-key command**, route via `router.target_shard_and_hash(key)` and implement the
  core logic on `RudisTable` (or `src/shard.rs`). If it's a hot single-key command, check whether
  it can participate in `src/connection/squash.rs` without flushing `remote_batches`.
- For a **server- or cluster-level command** with no key (like `CLUSTER MYSHARDID`), handle it
  directly in `src/connection/` or `src/cluster.rs` without hopping across shards.
- For a **multi-key command**, check `cross-shard-strict` semantics (documented in
  `docs/differences.md`) and batch remote keys per shard using `router.execute_remote_many` or
  `squash.rs` folding.

**Step 4 — Encode mutations deterministically for AOF & replication (`src/aof/encode.rs`).** This is
the single most important rule for write commands: **Rudis has no generic fallback serializer for
AOF or replication.** Every mutating command must have an explicit arm in `command_to_resp` that
re-encodes the command into its deterministic effect (for example, turning relative `EX 10` into
absolute `PEXPIREAT <ms>`, or turning random `SPOP` into `SREM <removed_member>`). If you forget
this step, standalone tests will pass while AOF restart and replication tests silently diverge!

**Step 5 — Respect RESP2 vs. RESP3 (`src/connection/resp_write.rs`).** Whenever your command
returns a map (`%N`), set (`~N`), floating-point double (`,`), or null (`_\r\n` vs `$-1\r\n`),
check `CURRENT_CLIENT_RESP3` so RESP3 SDKs like `redis-py 8` and `valkey-glide` decode it natively.

**Step 6 — Test at the right layer.** Add a fast unit test in the module's `tests.rs` and an
end-to-end TCP test in `tests/e2e_commands.rs` (or `tests/e2e_cluster.rs` / `tests/e2e_replication.rs`).
If Redis has a TCL suite covering the feature, run that suite directly against your release build.

---

## Five Engineering Invariants That Reviewers Strictly Enforce

Understanding *why* these five rules exist will save you multiple review round trips:

1. **Never block a Monoio shard event loop.** Every shard thread multiplexes hundreds or thousands
   of client connections on one `io_uring`/epoll loop. Calling `std::thread::sleep`, blocking
   `std::net`, or heavy synchronous file I/O inside a shard task stalls every other client on that
   core. Always use `monoio::time::sleep` or async I/O.
2. **Document every `unsafe` block with `// SAFETY:`.** The crate enables
   `#![deny(clippy::undocumented_unsafe_blocks)]`, so clippy will fail any undocumented `unsafe`.
   If your PR touches `src/compact.rs` or `src/smallhash.rs`, also run `scripts/miri_compact.sh`
   or `scripts/miri_smallhash.sh` to verify there is zero undefined behavior.
3. **Protect compile-time struct sizes.** `RudisEntry == 40 B`, `RudisValue == 16 B`,
   `CompactKey == 24 B`, and `CompactResp == 64 B` are compile-time assertions. Adding 8 bytes to
   `RudisEntry` adds +80 MB across 10 million keys.
4. **Never hide a real bug in `scripts/tcl_skips/`.** Skip entries are exclusively for documented
   architectural differences (like no `fork()`), with a clear comment explaining why.
5. **One logical change per commit, with Conventional Commit headers.** Keep commits focused
   (`feat(cluster): ...`, `fix(commands): ...`, `perf(table): ...`) so `git bisect` and
   `--pre-push` per-commit checks stay fast and clean.

---

## Your Local Dev & Verification Loop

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

Ready to pick up your first issue? Browse [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue)
and [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) on GitHub —
**Issue #1** (`CONFIG GET` gaps) and **Issue #2** (`CLUSTER MYSHARDID`) are self-contained,
well-scoped first PRs, and the automated PR Pre-Review workflow will check your branch as soon as
you open it.

---

# Part 8: Profiling & Optimizing Every Subsystem with Linux `perf`


Benchmarking only `SET` and `GET` hides half of a real database. Once Rudis `v0.1.0` shipped, we
audited **every remaining user-facing subsystem** — RDB snapshots (including 8-process single-VM
Valkey), AOF persistence, Pub/Sub & Sharded Pub/Sub, RediSearch & HNSW vector search, Lua
scripting, Streams, JSON, Probabilistic structures, Blocking `BLPOP`, and ACL / TLS 1.3 — on 8
physical cores (`[8-15]` server, `[0-7]` client) against **Valkey 8.1.9** and **Dragonfly v1.39.0**.

Wherever Rudis trailed, we refused to guess: we attached Linux `perf record -e task-clock:u`, read
the exact CPU symbols, fixed the root cause, and re-ran the paired A/B benchmark. Four profiling
cycles turned two lagging subsystems (**Pub/Sub** and **RediSearch/HNSW**) into **2.1×–19.6×
speedups** that overtook both competitors across every query and fan-out workload.

---

## Full-Subsystem Baseline: Where Rudis Already Led

Before touching a single line of hot-path code, the new subsystem suites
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

Two areas clearly lagged on the initial runs: **Pub/Sub fan-out/multi-channel throughput** and
**RediSearch / HNSW**. Below is the exact `perf` trail for each.

---

## Cycle 1: Pub/Sub & Sharded Pub/Sub (+115% to +248%, `6740198`)

- **Background:** Rudis's `PubSubHub` lives per-shard (`Rc<RefCell<PubSubHub>>`) and uses a
  lock-free `presence_table` bitmap to skip shards with zero subscribers on a channel. On the
  no-subscriber fast path, Rudis already hit **3.38M pub/s** (3.95× Valkey). Yet on 1→100 fan-out
  (P8), Rudis delivered only **2.66M msg/s** vs. Dragonfly's **6.14M msg/s**, and on 64ch/64sub
  `PUBLISH` (P16) it trailed both Valkey and Dragonfly (`394K` vs. `556K` / `511K pub/s`).
- **Problem (`perf record -e task-clock:u`, 6K samples, 0 lost):** Over **22% of CPU** sat inside
  `flume` responder channels (`<flume::Sender<usize>>::send`, `RecvFut::poll_inner`, `Waker`
  queues) and `IoUringDriver::inner_park`. Why? `Command::Publish` and `Command::Spublish` were
  not handled in `src/connection/squash.rs`, so every single command inside a P8/P16 pipeline fell
  back to `Router::publish` / `Router::spublish`, executing **8–16 sequential cross-shard
  round-trips** instead of one batched round-trip — which also prevented subscriber sockets from
  coalescing the burst into a single `io_uring` write. Meanwhile, `PubSubHub::publish` checked
  `self.client_resp3.contains(client_id)` and `CURRENT_COMMAND_CLIENT_ID.get()` on every subscriber.
- **Fix:**
  1. Folded `Command::Publish` (using `presence_table` + `folded_int_sums`) and `Command::Spublish`
     (routed by `target_shard_for_slot`) directly into `src/connection/squash.rs`'s
     `remote_batches`.
  2. Handled `Command::Publish` and `Command::Spublish` directly inside `ShardMessage::Batch`
     (`src/server.rs`), delivering to `cross_shard_pubsub` and writing the integer count straight
     into the lock-free `BatchResponder` slot (zero `flume` responder allocation).
  3. Hoisted `self_cid` and `has_resp3` outside `PubSubHub::publish`'s subscriber loop
     (`src/pubsub.rs`).
- **Outcome ([`docs/benchmarks/pubsub.md`](../benchmarks/pubsub.md)):**

| Pub/Sub Workload (8 Cores, 64 B) | Rudis Before | **Rudis After** | Speedup | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **No-Sub `PUBLISH` (P16)** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 Fan-Out (P8)** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH` (P16)** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH` (P16)** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 E2E p99.9 Latency** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

---

## Cycle 2: RediSearch Algorithmic & HNSW `perf` Optimizations (`155710b`, `74cd336`)

- **Background:** Benchmarking **20,000 × 128D clustered FLOAT32 embeddings** (50 semantic
  clusters, exact brute-force ground truth over 100 queries) revealed a stark contrast: Rudis
  delivered **99.1% Recall@10** vs. Dragonfly's **72.9%**, but trailed sharply in QPS (`2,779` vs.
  `15,517` KNN-10; `1,217` vs. `4,463` TAG+KNN) and memory (`12,124` vs. `2,815 B/doc`).
- **Problem:** Code inspection plus `perf record -e task-clock:u` (10K samples, 0 lost) exposed two
  layers of waste:
  1. **O(N) hidden scans & duplicate vector storage (`src/search.rs`):** `knn_search` scanned all
     20,000 `DocMeta` entries on *every* KNN query just to compute `has_multi_chunks: bool`;
     `QueryAst::TagFilter` had no inverted index (O(N) scan of all 20,000 docs); `bm25_score`
     re-hashed the term and recomputed `ln()` on every posting; and `add_hash_document` converted
     each 512 B binary vector into a ~1.5 KB UTF-8 lossy `\u{FFFD}` string in `doc.fields` *and*
     duplicated single-chunk vectors into `multi_vector_fields`.
  2. **HNSW inner-loop CPU (`src/vector.rs`):** `cosine_distance_avx2` alone consumed **49.8% of
     CPU** (recomputing 3 dot products + `sqrt` on every edge comparison), and
     `HnswIndex::search_layer`'s per-query `HashSet<usize>` (`Sip13Rounds` + `reserve_rehash` +
     `do_rallocx`) consumed **10.1% of CPU**.
- **Fix:**
  - Added O(1) `multi_chunk_counts`, an inverted `tag_index`, hoisted `idf`/`inv_avgdl`,
    smallest-first posting-list `And` intersection, `select_nth_unstable_by` top-K selection, and
    eliminated binary vector UTF-8 conversion and duplicate `multi_vector_fields` storage.
  - Precomputed `inv_norm: f32` on `HnswNode` (reducing Cosine distance to a single SIMD
    `dot_product` with zero `sqrt` and zero `Cow`), and replaced `HashSet<usize>` with a
    thread-local generation-stamped `VisitedTable` (`Vec<u32>` + `epoch` — zero allocation, zero
    `memset`, zero SipHash).
- **Outcome:** `Pure HNSW KNN-10` jumped **4.1×–5.4×** (`2,779 → 11.4K–15.1K QPS`, keeping **99.1%
  Recall@10**), `TAG+KNN` jumped **6.33×** (`1,217 → 7,700 QPS`, **+72.5% faster than Dragonfly**),
  RAM dropped **−30.1%** (`12,124 → 8,479 B/doc`), and ingestion rose **+40.4%**.

---

## Cycle 3: Full-Text BM25 & `evaluate_ast` (8.86× to 18,464 QPS, `29246bf`)

- **Background:** Even after Cycle 2, Full-Text BM25 (`@title:(topic_k engine)`) sat at 7,718 QPS vs.
  Dragonfly's 16,180 QPS.
- **Problem (`perf record -e task-clock:u`, 38K samples, 0 lost):** **>77% of CPU** was spent inside
  `evaluate_ast` (47.3%), `std::collections::HashMap` SipHash on `u32` `DocId`s (16.2%), and
  `QueryAst::FieldScope` allocating a second `HashMap` and re-hashing every matching doc (13.7%).
- **Fix (`src/search.rs`):**
  1. Added a dense `doc_lens: Vec<u32>` array indexed directly by `DocId` (O(1) L2 array load
     instead of SipHash `id_to_meta` lookup in every posting loop).
  2. Switched `DocScoreMap`, `id_to_meta`, and `key_to_id` to `hashbrown::HashMap` (foldhash).
  3. Changed `QueryAst::FieldScope` to mutate `sub_scores.retain(...)` in place.
- **Outcome ([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md)):**
  - **Full-Text BM25:** `2,083 → 7,718 → 18,464 QPS` (**8.86× vs. baseline**, p50 **1.47 ms**,
    **+14.1% faster than Dragonfly's 16,180 QPS**).
  - **Text Pre-Filter KNN-10:** `1,378 → 7,238 → 11,735 QPS` (**8.52× vs. baseline**).

---

## Cycle 4: Eliminating Global `SEARCH_INDICES` Double-Indexing (14.0× Faster Ingestion, Beats Dragonfly on All 4 Queries)

- **Background:** After Cycle 3, Rudis led Dragonfly on BM25 and `TAG+KNN`, yet 20K-doc HNSW+TEXT+TAG
  ingestion still crawled at **1,491 docs/s** (13.42 s vs. Dragonfly's 0.56 s) and consumed
  **8,479 B/doc** (181.6 MB PSS vs. Dragonfly's 109.5 MB).
- **Problem:** Auditing `src/connection/cmd_meta.rs`, `src/connection/local_command/json.rs`, and
  `src/shard.rs::init_search_index` revealed a costly legacy hangover: every `ShardDb` *already*
  maintained its own lock-free per-shard `search_indices` map and `Router::ft_search` *already*
  scattered queries across shards — yet every `HSET`, `JSON.SET`, `DEL`, and `FT.CREATE` backfill
  *also* called `crate::search::index_document_hook` / `delete_document_hook` on the legacy global
  `SEARCH_INDICES` `RwLock<InvertedIndex>`. That serialized all 8 cores onto one global write lock
  during ingestion *and* built a second unused 20,000-node HNSW graph in RAM (~63 MB of dead memory
  polluting L3 cache and TLB).
- **Fix:**
  1. Added `SearchIndexStats` + `ShardMessage::SearchInfo` / `Router::ft_info` (scatter-gather stats
     across shards) and `ShardMessage::SearchAddDoc` / `Router::ft_add` (routed to `doc_id`'s owning
     shard), so zero read or write command needs documents in the global `SEARCH_INDICES`.
  2. Removed all global `index_document_hook` / `delete_document_hook` / `global_idx.write()` calls
     from `reindex_hash_for_search`, JSON mutations, `DEL`/`UNLINK`, and `init_search_index` —
     leaving `SEARCH_INDICES` strictly as a lightweight schema registry.
- **Outcome ([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md)):**

| Search / HNSW Workload (20K × 128D, 8 Cores) | Rudis Baseline | Rudis Cycle 3 | **Rudis Cycle 4** | Total Gain | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **Ingestion (20K HNSW+TEXT+TAG)** | 1,062 docs/s | 1,491 docs/s | **20,831 docs/s (0.96 s)** | **19.62×** | 35,880 docs/s (0.56 s) |
| **Memory Footprint** | 12,124 B/doc | 8,479 B/doc | **4,791 B/doc (111.4 MB)** | **−60.5%** | 2,930 B/doc (109.5 MB) |
| **Pure HNSW KNN-10** | 2,779 QPS | 11,426 QPS | **19,742 QPS (99.3% Recall)** | **7.10×** | 17,517 QPS (74.5% Recall) |
| **TAG Pre-Filter KNN-10** | 1,217 QPS | 7,700 QPS | **11,585 QPS** | **9.52×** | 4,795 QPS |
| **Full-Text BM25** | 2,083 QPS | 18,464 QPS | **21,769 QPS** | **10.45×** | 16,206 QPS |
| **Text Pre-Filter KNN-10** | 1,378 QPS | 11,735 QPS | **15,647 QPS** | **11.35×** | 13,384 QPS |

---

## Security Bonus: Closing the Lua Sandbox Gap (`0f0d483`)

- **Background:** While auditing scripting performance, we inspected `src/scripting.rs` and found
  that `ScriptVm::new()` initialized VMs with `mlua::Lua::new()` (`StdLib::ALL_SAFE`).
- **Problem:** Although `dofile`, `loadfile`, `print`, and most of `os` were stripped, `io`
  (`io.open`/`io.popen`), `package` (`package.loadlib`/`require`), and binary `load()` remained
  reachable in `EVAL` and `FCALL`.
- **Fix:** Switched VM creation to `new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8
  | MATH | COROUTINE | OS)` so `IO`, `PACKAGE`, and `DEBUG` are never loaded into the C Lua state,
  and wrapped `load` to enforce text-only (`"t"`) chunks.
- **Outcome:** `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` verifies that `io`,
  `package`, `require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are blocked in
  both `EVAL` and `FCALL`, with zero regression across all 30 `e2e_scripting` tests.

---

## Takeaways

Every major speedup in this pass followed the same discipline: **measure on realistic workloads,
profile with `perf`, fix the exact top symbol, and verify with a paired A/B run**. Eliminating
per-command cross-shard `flume` hops gave Pub/Sub a **3.5×** jump; precomputing `inv_norm`,
replacing `HashSet` + SipHash with dense arrays and foldhash, and removing redundant global
`SEARCH_INDICES` double-indexing gave Search/HNSW a **7.1×–19.6×** jump — overtaking Dragonfly v1.39
on all four query workloads while matching its memory footprint and delivering **99.3% vs. 74.5%
Recall@10**.
