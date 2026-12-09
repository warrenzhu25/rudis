> **Language:** **English** | [中文](zh-CN/06-taming-skew-transactions-and-lua-sandbox.md)

# Part 6: Taming Skew, 1.19M tx/s Striped Transactions, and Per-Core Lock-Free Lua

*Part 6 of [How Rudis Works Internally](README.md).*

Every thread-per-core database looks effortless on a uniform random key distribution: partition keys across $N$ cores, eliminate global locks, and watch throughput scale linearly. Real production workloads are rarely uniform. They stress shared-nothing architectures along four predictable axes:

1. **Hot Slots (`{tenant_a}:*`):** A single hash tag funnels 100K keys into one Cluster slot, pinning 100% of that tenant's CPU onto 1 core while the other 7 sit idle—and spiking tail latency for every "noisy neighbor" slot sharing that core.
2. **Single Hot Keys (`config:global`):** One string key absorbs 50%+ of all `GET` traffic; 7 out of 8 connections pay cross-core mailbox hops on every read.
3. **Cross-Shard Atomic Lua & `MULTI/EXEC`:** Keys live on different cores, yet scripts and transactions must execute strictly atomically without deadlocks or 2PL lock convoys.
4. **Mixed 80% `MGET` / 20% `MSET` Pipelines:** A global optimistic write epoch shines on 100% `MGET` or 100% `MSET`, then collapses the moment reads and writes run concurrently.

This sixth part of the series traces how Rudis solves all four without sacrificing linearizability or single-shard speed:

1. **Background:** Why naive thread-per-core stalls under skew and cross-shard atomicity.
2. **Architecture:** Per-core lock-free Lua VMs & sandbox hardening, `ShardTxLock` + no-convoy VLL, 2-tier auto hot-slot sub-sharding, coherent hot-key shadow cache, and key-striped seqlocks + pipelined VLL `MULTI/EXEC`.
3. **Bottlenecks & Optimizations:** Lifting cross-shard Lua **+7.00×** (`89.0K ops/s`), mixed `MGET`/`MSET` **+7.40×** (`377K ops/s`), and pipelined `MULTI/EXEC` to **`1.19M tx/s`** (**4.61×** Dragonfly).
4. **Deep Engineering Lessons:** Root-causing a 100%-reproducible pipelined cross-shard `MSET` torn-read bug before promotion, plus guarding parallel `EXEC` ACLs and multi-threaded Cluster fast paths.
5. **Benchmarks:** Consolidated 8-core comparisons against Valkey 8.1.9 and Dragonfly v1.39, with honest trade-offs.

---

## 1. Background: Four Failure Modes of Shared-Nothing Engines

In a single-threaded engine like Redis or Valkey, cross-key atomicity is trivial—everything runs on one thread—at the cost of hitting a single-core CPU ceiling. A thread-per-core engine unlocks linear multi-core scaling, but introduces four structural hazards:

- **Lock convoys on multi-shard transactions:** With $N = 8$ shards and 2 shard locks per cross-shard script, Little's Law bounds concurrency to $\text{Throughput} \le N / (2 \times T_{\text{hold}})$. Every microsecond spent holding `s0` while waiting for `s1`—or waiting on `eventfd` + `io_uring_enter` wakeups—slashes peak throughput.
- **Hash-tag hot slots:** In Cluster mode, `{hot}:user_1 .. {hot}:user_100000` all map to one CRC16 slot (`6093`), saturating 1 core on CPU-heavy Lua while starving neighboring slots on that core.
- **Single-key fan-in:** Even with pipeline squashing, 100% reads on `hotkey:1` still bounce 7/8 of connections across core mailboxes.
- **Global epoch false conflicts:** Under 80% `MGET` / 20% `MSET` over 50K keys, a 10-key `MGET` and 10-key `MSET` overlap only **0.2%** of the time—yet a single global `XSHARD_EPOCH` forces *every* `MGET` to fail its optimistic check and fall back to exclusive locks.

---

## 2. Architecture: Per-Core Lua, Lock-Free VLL, Skew Defenses, and Striped Transactions

### Per-Core Lock-Free Lua VMs & Sandbox Hardening (`src/scripting.rs`)

| Design Axis | Redis / Valkey | Dragonfly | Rudis (`src/scripting.rs`) |
| :--- | :--- | :--- | :--- |
| **Lua VM Ownership** | 1 global Lua 5.1 VM on the main thread | Per-shard VMs; multi-shard takes a global coordinator barrier | **1 private Lua 5.1 VM per shard core** (zero global VM lock) |
| **Single-Shard `EVAL`** | Serializes behind every other command | Local on owning shard | **100% local on owning core**, scaling linearly across cores |
| **Multi-Shard `EVAL`** | Trivially atomic (1 thread) | Global hop / barrier across shards | **No-convoy VLL** (`ShardTxLock` / `KeyTxLocksGuard`, **89.0K ops/s**) |
| **Sandbox Hardening** | Basic `os`/`io` removal | Basic sandbox | Strict sandbox: strips `os`/`io`/`debug`/`dofile`/`loadfile`, enforces instruction & memory ceilings, isolates panics |

When all declared `KEYS[1..n]` map to one shard (the 99% case with `{hash_tag}`), Rudis runs directly against `LocalDb` with zero cross-core hops. Like Redis 7+, Rudis replicates the **deterministic write effects** of Lua scripts wrapped in a single `MULTI ... EXEC` block rather than re-executing script bodies on replicas.

### Lock-Free `ShardTxLock` & No-Convoy 2-Shard Try-Lock (`src/router.rs`)

```text
Client on shard c  ──(if c ∈ {s0, s1}: 0 hop!)──► Coordinator (uniform across 0..7)
                                                        │
                     1. Try-lock s0 (~5 ns AtomicBool)  │  No mailbox wakeup!
                     2. Try-lock s1 (~5 ns AtomicBool)  │  If s1 busy: release s0,
                                                        │  await s1, retry s0!
                     3. Run Lua locally; remote redis.call via ScriptExec (8,192-iter spin)
                     4. Release s1, s0 (~5 ns AtomicBool, FIFO direct handoff)
```

- **~5 ns uncontended fast path (`ShardTxLock`):** An `AtomicBool` fast path with Dekker `SeqCst` handoff into a cancel-safe FIFO `VecDeque<flume::Sender<()>>` only when contended—zero heap allocations and zero `io_uring` wakeups.
- **No-convoy 2-shard try-lock:** If `s0` succeeds and `s1` is busy, Rudis immediately **releases `s0`**, awaits `s1`, and retries `s0`. After 4 retries it falls back to strict ascending order (`s0 < s1 < ...`), guaranteeing zero deadlocks and zero starvation.
- **Uniform 8-core coordinator placement:** If the client's shard is in `S(T)`, it coordinates locally (zero `RunScript` hop); otherwise `(s0 + s_last) % len` distributes coordination evenly across all cores.

### 2-Tier Auto Hot-Slot Sub-Sharding & Intra-Node Rebalancing

Reusing `Router::slot_owners` (`16,384` entries + `sync_slot_tables()` barrier), scatter-gather `MGET`/`MSET`, and no-convoy VLL Lua, Rudis handles hot slots inside one node with zero client or Cluster topology changes:

```text
Normal Slot (99.9%)   : slot_owners[s] = shard_id        ──► 1 core, zero overhead
Tier 2 (Noisy Neigh.) : rebalance_slot_intra_node(s, id) ──► atomic key move to idle core
Tier 1 (Hot Slot)     : slot_owners[s] = SUBSHARDED_SLOT ──► full-key hash across ALL 8 cores!
                                                             (same-slot Lua stays atomic via VLL;
                                                              different-slot still returns -CROSSSLOT)
```

- **Zero-contention sampling:** Thread-local `[u64; 16384]` counters flush top slots every 100 ms.
- **Tier 1 (Auto Hot-Slot Sub-Sharding):** When a concrete slot exceeds `50.0K ops/s` and `≥50%` of its core's traffic, Shard 0 acquires `ShardTxLock`, drains its entries (preserving RDB encoding and millisecond TTLs), fans them across all cores via `subshard_for_key(key, num_shards)` (hashing the full raw key, ignoring `{...}`), and atomically flips `slot_owners[slot] = SUBSHARDED_SLOT`.
- **Tier 2 (Noisy-Neighbor Rebalancer):** When `max_shard >= 1.5 × avg_shard` (`≥10.0K ops/s`), Shard 0 moves the hottest concrete slot off the busiest core to the least-loaded core. Controlled via `CONFIG GET/SET hot-slot-rebalance yes|no` (default `yes`).

### Per-Shard Coherent Hot-Key Shadow Cache (`src/hot_cache.rs`)

For single hot keys (`hotkey:1`), Rudis maintains a 64-bucket coherent shadow cache (`CONFIG GET/SET hot-key-cache yes|no`, default `yes`):

- **Zero cold-path overhead:** A global `HOT_KEY_CACHE_ANY: AtomicBool` starts `false` (~0.3 ns relaxed load on cold workloads).
- **1/64 remote-`GET` sampling:** After 16 sampled hits (~1,024 remote reads), the key is promoted with a pre-encoded `CompactResp::RawBytes` bulk string (`$N\r\n<val>\r\n`).
- **Zero-lock L1 reads + linearizable coherence:** Each shard reads from a 64-slot thread-local L1 array validated against `BUCKETS[idx].epoch.load(Acquire)`. `SET` updates the cached string in place and bumps `epoch` (`Release`) before returning `+OK`; `DEL`/`INCR`/`EXPIRE`/`FLUSH`/eviction clear the bucket first. A stale-promotion guard (`before_epoch`) aborts promotion if any write intervenes, and keys with an active TTL are never promoted.

### Striped Key Seqlocks & Pipelined VLL Transactions (`src/connection/tx.rs`)

- **Key-striped epoch seqlocks (`KEY_STRIPES`):** Originally 1,024 stripes (later widened to **65,536 `u16`-indexed stripes**, 512 KiB, to eliminate birthday-paradox false conflicts), each packing an active-writer count in the top 16 bits and a monotonic write epoch in the low 48 bits. Disjoint `MGET`s and `MSET`s run 100% lock-free in parallel across all cores.
- **1,024-stripe key-level VLL locks (`KeyTxLocksGuard`) + `try_execute_tx_pipeline_squashed()`:** Per-shard cache-padded Dekker counters (`KEY_TX_ACTIVE[64]` ↔ `SHARD_TX_ACTIVE`) eliminate 8-shard convoy contention, while clean pipelines of `≥2` `[MULTI, <GET/SET/INCRBY>, EXEC]` transactions acquire the union of key-stripe locks once in ascending order and dispatch all `K` transactions in **one single cross-shard RTT** (preserving per-shard FIFO read-your-own-write order).

---

## 3. Bottlenecks & Optimizations

1. **Cross-shard atomic Lua (`12.7K` → `89.0K ops/s`, `+7.00×`):** A 4-second `perf` capture on our Shard-0 coordinator showed only 2.0/8 cores active and ~45 µs `eventfd` lock/unlock wakeups. Moving through distributed VLL (`46.2K`) → lock-free `ShardTxLock` + uniform coordinator (`55.6K`) → no-convoy 2-shard try-lock reached **`89.0K ops/s`**, beating Dragonfly v1.39 (`82.4K ops/s`) by **+8.0%** while keeping single-shard Lua untouched at **`354K–378K ops/s`** (**2.19×–2.38×** Dragonfly).
2. **Mixed 80% `MGET` / 20% `MSET` (`50.9K` → `377K ops/s`, `+7.40×`):** `squash.rs` previously disabled pipeline squashing on 83.2% of mixed P=8 batches, while the global `XSHARD_EPOCH` forced nearly every `MGET` into 20 µs retry sleeps. Adding key-striped seqlocks + mixed-pipeline folding cut p50 latency from `4.77 ms` → **`0.50 ms`** and lifted throughput to **`377K ops/s`** (**1.73×** Valkey 8.1.9, **1.56×** Dragonfly v1.39).
3. **Pipelined cross-shard `MULTI/EXEC` (`1.19M tx/s`, `4.61×` Dragonfly):** `perf` on pipelined `MULTI/EXEC` (`P=4`, `P=16`) revealed **60% CPU idle in `IoUringDriver::inner_park`** because each transaction awaited its own cross-shard RTT sequentially. Adding `try_execute_tx_pipeline_squashed()` and fixing `can_parallel` to bail only when `router.over_maxmemory()` is actually true lifted `32c, P=4` to **`696K tx/s`** (**3.22×** Dragonfly) and `32c, P=16` to **`1.19M tx/s`** (**4.61×** Dragonfly).

---

## 4. Deep Engineering Lessons

### Lesson 1: Catching a 100%-Reproducible Pipelined `MSET` Torn-Read Bug Before Promotion

Running our full cross-shard atomicity E2E gate (`test_cross_shard_mget_sees_mset_and_exec_whole_e2e`) before nightly promotion caught a severe concurrency bug that never appeared in single-command tests:

- **Root cause:** Single-command `MSET` went through `router.mset_atomic()` (protected by `XShardKeyWriteGuard`), whereas pipelined `[MSET, PING]` hit `write_fast_path && Command::Mset` in `src/connection/squash.rs` **without acquiring `XShardKeyWriteGuard`**. Under concurrent `MGET`s, that omission produced **40%–99% torn reads** (`~6,000 / 13,000` reads observing half-applied `MSET`s).
- **Fix:** Kept 1-RTT `MSET` pipeline folding **under `folded_mset_guards: SmallVec<[XShardKeyWriteGuard; 4]>`** held until `flush_remote_batches_for` completes, added stripe-overlap checks against `pending_mget_snaps`, widened `KEY_STRIPES` from 1,024 to **65,536 stripes** (512 KiB) to kill birthday-paradox false conflicts, and sharded `XSHARD_LOCKFREE_WRITERS` per core.
- **Outcome:** Torn reads dropped from `~6,000 / 13,000` to **`0 / 13,000` (100% pass)** for both `MSET` and `EXEC`, with zero throughput regression.

### Lesson 2: Fast Paths Must Preserve Every Slow-Path Security & Routing Invariant

Two other pre-release catches reinforced the exact same engineering rule:
- **Parallel `EXEC` ACL bypass (`src/connection/tx.rs`):** Our security audit caught that `can_parallel` could bypass custom ACL restrictions on the `default` user; gating it with `&& !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)` closed the bypass with zero overhead on default configs.
- **Multi-threaded Cluster fast-path routing (`88a413d`):** While building `scripts/benchmark_hot_slot.py`, our baseline immediately caught `GET`/`SET`/`INCREX` and `squash.rs` calling standalone `target_shard(key, num_shards)` instead of `router.target_shard(key)` in single-port Cluster mode—causing 7/8 of connections to miss keys written on other cores. Every fast path must go through the exact same routing and security gates as the slow path.

---

## 5. Benchmarks & Trade-Offs

All benchmarks below were measured on a **32-physical-core Linux VM** (8 dedicated server cores `[8-15]`, 8 client cores `[0-7]`) as a historical comparison against **Valkey 8.1.9** (`--io-threads 8`) and **Dragonfly v1.39** (`--proactor_threads=8`).

### Pipelined Cross-Shard `MULTI/EXEC` Transactions (2 Disjoint Keys/tx, 8 Cores)

| Concurrency / Pipeline | Dragonfly v1.39 (8 Cores) | **Rudis 0.1.0 (8 Cores)** | Speedup vs. Dragonfly |
| :--- | ---: | ---: | :---: |
| **`1c, P=1`** | 4.90K tx/s | **9.20K tx/s** | **1.88×** |
| **`8c, P=1`** | 50.0K tx/s | **124K tx/s** | **2.48×** |
| **`32c, P=4`** | 216K tx/s | **696K tx/s** | **3.22×** |
| **`32c, P=16`** | 258K tx/s | **1.19M tx/s** | **4.61×** |

### Cross-Shard Atomic Lua Progression (P=8, 2-Key `DECR+INCR`, 87.5% Cross-Shard, 8 Cores)

| Stage / Engine | Throughput | Speedup vs. Baseline |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask coordinator | 12.7K ops/s | 1.00× |
| Rudis — Distributed VLL (mailbox `ScriptLock`) | 46.2K ops/s | +3.63× |
| Rudis — Lock-free `ShardTxLock` + uniform coordinator | 55.6K ops/s | +4.37× |
| **Rudis — No-Convoy 2-Shard Try-Lock (final)** | **89.0K ops/s** | **+7.00× (+8.0% vs. Dragonfly)** |
| Dragonfly v1.39 (8 cores) | 82.4K ops/s | — |
| Valkey 8.1.9 (single-threaded execution engine) | 280K ops/s | — |

### Skew & Mixed-Pipeline Summary (8 Physical Cores)

| Workload Pattern | Rudis Baseline | **Rudis 0.1.0 Final** | Valkey 8.1.9 | Dragonfly v1.39 | Rudis Highlight |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`HOT-GET`** (`{hot}` slot, P16) | 4.10M ops/s (0.49 ms) | **3.87M ops/s (0.54 ms)** | 1.03M ops/s (1.71 ms) | 1.30M ops/s (4.80 ms) | **2.97×** Dragonfly (**8.9×** lower p99) |
| **`NOISY-NEIGHBOR` p99** (P1) | 0.37 ms | **0.22 ms (−40.5%)** | 0.95 ms | 3.12 ms | **4.3×** vs. Valkey, **14.2×** vs. Dragonfly |
| **`HOT-LUA-1K`** (P8, 1-key) | 77.1K ops/s | **371K ops/s (+4.82×)** | 327K ops/s | 223K ops/s | **+13.5%** vs. Valkey, **1.67×** Dragonfly |
| **`HOT-LUA-2K`** (P8, 2-key atomic) | 64.4K ops/s | **86.5K ops/s (+34.3%)** | 244K ops/s | 164K ops/s | Strictly atomic across all 8 cores |
| **Single Hot Key (`100% GET`, P16)** | 3.29M ops/s (1.74 ms) | **4.17M ops/s (0.46 ms)** | 1.06M ops/s (1.59 ms) | 911K ops/s (5.02 ms) | **4.58×** Dragonfly (**11×** lower p99) |
| **Single Hot Key (`95:5 GET:SET`)** | 3.34M ops/s (1.71 ms) | **4.01M ops/s (0.55 ms)** | 1.04M ops/s (1.63 ms) | 903K ops/s (5.12 ms) | **4.44×** Dragonfly (**9.3×** lower p99) |
| **Mixed 80/20 `MGET`/`MSET`** (P8) | 50.9K ops/s (p50 4.77 ms) | **377K ops/s (p50 0.50 ms)** | 218K ops/s (1.14 ms) | 241K ops/s (0.97 ms) | **+7.40×** baseline; **1.56×** Dragonfly |

### Honest Trade-Offs

- **Single-threaded Valkey still leads on arbitrary 2-key cross-shard Lua** (`280K ops/s` vs. Rudis `89.0K ops/s` and Dragonfly `82.4K ops/s`) because a single thread pays zero inter-core lock or remote-exec coordination. Where possible, colocate related Lua keys with `{hash_tags}` to unlock Rudis's `354K–378K ops/s` single-shard fast path.
- **Hot-key shadow cache excludes TTL keys** so reads can never race past lazy expiration; hot keys with TTLs continue using the normal owner-shard path.

### Reproduce Yourself

```bash
cargo build --release
# Hot-slot, single hot-key, cross-shard Lua & mixed MGET/MSET suite
python3 scripts/benchmark_hot_slot.py
# Cross-shard MSET & MULTI/EXEC torn-read E2E verification
cargo test --release --test e2e_transactions -- test_cross_shard_mget_sees_mset_and_exec_whole_e2e
```

---

*Previous: [Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling](05-cluster-ha-and-live-autoscaling.md) | Next: [Part 7: NVMe Tiering and AI KV-Cache](07-nvme-tiering-and-ai-kv-cache.md) | [Series Index](README.md)*
