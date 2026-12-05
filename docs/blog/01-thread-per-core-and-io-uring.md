> **Language:** **English** | [中文](zh-CN/01-thread-per-core-and-io-uring.md)

# Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh

*Part 1 of [How Rudis Works Internally](README.md).*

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
