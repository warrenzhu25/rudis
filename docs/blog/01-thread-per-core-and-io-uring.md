> **Language:** **English** | [中文](zh-CN/01-thread-per-core-and-io-uring.md)

# Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh

*Part 1 of [How Rudis Works Internally](README.md).*

Every Redis-compatible server eventually hits the same architectural wall: **how do you scale
across 16–64 CPU cores without losing your gains to lock contention, cache-line bouncing, or
cross-thread coordination?**

The three modern engines take three fundamentally different paths:

| Dimension | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **Execution model** | 1 command thread + N I/O threads | Shared-nothing C++ fibers (Helio) on `io_uring` | Shared-nothing Rust async tasks (Monoio) on `io_uring` |
| **Ingress balancing** | Main thread `accept()` → round-robin to I/O threads | `SO_REUSEPORT` per thread | `SO_REUSEPORT` per core (4-tuple kernel hash) |
| **Cross-shard RPC** | None (single command thread owns all keys) | Proactor fiber messages + VLL | Lock-free per-core-pair SPSC ring mesh + `remote_batches` squashing |
| **Cross-shard `MGET`/`MSET`** | Trivial (single-threaded) | VLL lock acquisition across touched shards | Optimistic lock-free 4-atomic seqlock (`XShardWriteGuard`) with VLL fallback |
| **Replication wire** | Single-conn `PSYNC` + dual-channel | Custom per-shard `DFLY FLOW` | Standard Redis `PSYNC2` + dual-channel (+ master-side `DFLY FLOW`) |

This post digs into the actual mechanics inside Rudis's execution engine: how Monoio + `SO_REUSEPORT`
boots, how `src/connection/squash.rs` turns N-command pipelines into O(shards) hops, how our
4-atomic seqlock solved a **−98% `MSET` throughput collapse**, and what the 16-core EPYC numbers
actually show.

---

## 1. Booting a Shared-Nothing Core (`src/server.rs`)

At startup, Rudis spawns `N` worker OS threads (`--threads`, default `min(cores, 8)`) and pins
worker `i` to physical core `i`. Each worker owns:

1. **A Monoio `io_uring` runtime** (or `epoll` legacy driver if `io_uring_setup` returns `EPERM` /
   `ENOSYS` — e.g., inside Docker's default seccomp profile). Every connection is a lightweight
   `!Send` async task (`monoio::spawn`) — no `Arc<Mutex<...>>` is needed for per-connection state.
2. **Its own `SO_REUSEPORT` TCP listener** (plus optional Unix domain socket listener via
   `--unixsocket`, using Linux `/proc/self/fd` binding when paths exceed `SUN_LEN`).
3. **Its own `Rc<RefCell<LocalDb>>`** (`RudisTable`, `TierManager`, `PubSub` shard, and `AofImage`
   snapshot state). Because `LocalDb` is `!Send`, the Rust compiler *statically guarantees* that no
   other thread can ever touch shard `i`'s hash table.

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

### Routing a Key
`Router::target_shard_and_hash(key)` computes a single 64-bit hash `h` (honoring Redis Cluster
`{hash_tag}` braces when present) and maps it to `target = shard_for_hash(h)`:
- **Local hit (`1/N`):** executes synchronously against `local_db` with zero channel traffic.
- **Remote hit (`(N-1)/N`):** pushes `(slot, key_hash, Command)` into the cross-shard mesh. Notice
  we pass the **precomputed `key_hash`** across the ring so the owning shard never re-hashes the
  key!

---

## 2. Pipeline Squashing: Turning 16 Hops into 1 Parallel Fan-Out (`src/connection/squash.rs`)

On a 16-core machine, **15/16** of single-key requests arrive on a non-owning core. Sending one
channel message per command would burn microseconds on ring wakeups and cache-line transfers.

Rudis's client loop drains up to `MAX_DRAIN_BATCH_CMDS` / `MAX_DRAIN_BATCH_BYTES` from the socket
in a single `read()` and hands the entire batch to `try_squash_pipeline` (`src/connection/squash.rs`):

```text
Socket read() → [SET k1 v1, MGET a b c, DEL x y, GET k2, INCR cnt]
                      │
                      ▼  single linear pass over parsed commands
   ┌──────────────────┼──────────────────────────────────────┐
   ▼                  ▼                                      ▼
Local shard        remote_batches[shard 1]               remote_batches[shard 3]
executes inline    [GET b, DEL x, GET k2]                [SET k1 v1, GET a, DEL y, INCR cnt]
into responses[]        │                                      │
                        └─────── 1 batched ShardMessage ───────┘
                                 flushed in parallel!
```

Look closely at how multi-key commands are folded into the **exact same per-shard batches**:
- **`MGET k1 k2 ... kn`:** Allocates `n` hidden slots at the tail of `responses[]`, executes local
  keys immediately into those slots, pushes `Command::Get(k)` for remote keys into
  `remote_batches[target]`, and records `(orig_idx, start_slot, n)` in `folded_mgets`. Once
  `flush_remote_batches` returns, `squash.rs` stitches those `n` slots into a single RESP array at
  `responses[orig_idx]`.
- **`DEL` / `UNLINK` / `EXISTS` / `TOUCH`:** Same folding trick, recording `(orig_idx, start_slot, n)`
  in `folded_int_sums` and summing the `INT_0`/`INT_1` replies into one integer reply.
- **`MSET`:** Under the fast path (`write_fast_path`), local pairs write immediately and remote
  pairs piggyback onto `remote_batches[target]` as `Command::Set`.

Because per-shard rings are **strictly FIFO**, an earlier `SET k 1` followed by `MGET k ...` in the
same pipeline is guaranteed to execute in order on `k`'s owning shard — **no intermediate barrier
flush is required!**

---

## 3. Solving the −98% Cross-Shard `MSET` Collapse: The 4-Atomic Seqlock (`src/router.rs`)

Standalone `MSET` (outside a single-key pipeline) must be **atomic with respect to concurrent
cross-shard `MGET`**: a reader running `MGET k1 k2` must never observe the new `k1` paired with the
old `k2`.

Our first implementation took VLL (Very Lightweight Locking) locks on every shard touched by both
`MGET` and `MSET`. Under concurrent `MSET` traffic, every `MSET` serialized behind every other
`MSET` — **collapsing throughput by −98%**.

Our fix (`src/router.rs:456-520`) is a **4-atomic optimistic seqlock with VLL fallback**:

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
            return None; // An MGET is reading under VLL locks; fall back to locks.
        }
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Some(Self { lock_free: true })
    }
}
```

How the two sides interact:
1. **Common case (writes):** `mset_atomic` calls `XShardWriteGuard::lock_free()`. As long as
   `XSHARD_LOCKED_READERS == 0`, it writes across shards **with zero shard locks**, bumping
   `XSHARD_EPOCH` on entry and exit. Concurrent `MSET`s scale linearly!
2. **Common case (reads):** `mget_atomic` reads `(epoch_before, writers_before)`, fetches all keys
   in parallel, then reads `(epoch_after, writers_after)`. If `writers_before == 0 && epoch_before
   == epoch_after`, the snapshot is linearizable — done in 1 round trip, zero locks!
3. **Contention fallback (no starvation):** If a concurrent `MSET` raced with `MGET` for
   `XSHARD_READ_ATTEMPTS` (3) tries, `MGET` enters `XShardLockedRead::begin()`: it increments
   `XSHARD_LOCKED_READERS`, awaits `XSHARD_LOCKFREE_WRITERS == 0` in 20 µs `monoio::time::sleep`
   steps, and then takes VLL locks in canonical shard-ID order (preventing deadlocks). New `MSET`s
   see `XSHARD_LOCKED_READERS > 0` and take the same VLL locks until the reader finishes.

---

## 4. Real 16-Core Benchmarks (AMD EPYC 7B13)

Measured with `scripts/benchmark_multicore_suite.py` (16 physical cores for server, 16 for
`memtier_benchmark`, 64 connections, 1 KB values, 3 interleaved rounds of 5 s, medians):

| Workload (16 cores) | Rudis | Dragonfly v2.1 | Valkey 9.2.0 (`--io-threads 16`) | Rudis vs. Dragonfly |
|---|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, no pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, no pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 random keys, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | **+141.2%** |
| `DEL` 10 random keys, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | **+111.1%** |

**Where Rudis does NOT win (and why):**
- **8 cores, unpipelined `SET` & 10-key `DEL`:** Valkey 9.2 beats Rudis because Valkey's single
  command thread pays zero cross-core channel latency, whereas 7/8 of Rudis's requests hop across
  the ring.
- **8 cores, 64 KB–256 KB `SET`:** Rudis is **0.82×–0.88×** Valkey because 7/8 of incoming `Bytes`
  buffers are allocated in the ingress core's jemalloc arena and freed in the owning shard's arena
  (cross-thread deallocation). By 4 MB (vLLM KV-cache blocks), memory bandwidth dominates and Rudis
  passes Valkey (**5.26 vs. 5.03 GB/s, 1.05×**).

---

## 5. One More Subtle Bug: The Pinned 984 KiB Query Buffer (`5db23c2`)

Under bursty large-command workloads (like a 1.04 MiB `SADD`), `BytesMut` grew to 2 MiB, split off
the 1.04 MiB command, and left **984 KiB** of spare capacity on the connection. Because our
client-loop shrink threshold `QUERY_BUF_KEEP_BYTES` was `1 MiB`, `984 KiB < 1 MiB` meant the buffer
was *never* shrunk on idle connections. Lowering `QUERY_BUF_KEEP_BYTES` to **512 KiB** and flushing
jemalloc's thread cache on large-buffer release (`df147da`) eliminated the bloat.

---

*Next up: [Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md).*
