> **Language:** **English** | [中文](zh-CN/09-taming-skew-hot-slots-hot-keys-and-cross-shard-atomicity.md)
>
> **Series:** [← Part 8: Profiling & Optimizing Every Subsystem](08-profiling-and-optimizing-subsystems.md) | [Index](README.md)

# Part 9: Taming Skew — Hot Slots, Single Hot Keys, Cross-Shard Lua, and Mixed `MGET`/`MSET`

Every thread-per-core database looks effortless on a uniform random key distribution: partition keys across $N$ cores, eliminate global locks, and watch throughput scale linearly.

Real production traffic is rarely uniform. It fails in four predictable ways:

1. **Hot Slots (`{tenant_a}:*`)**: A single tenant or hash tag funnels 100,000 keys into one Redis Cluster slot, pinning 100% of that tenant's CPU onto 1 core while the other 7 cores sit idle — and dragging down tail latency for every "noisy neighbor" slot sharing that core.
2. **Single Hot Keys (`config:global`, `promo:banner`)**: One string key absorbs 50%+ of all `GET`s. Even if that key owned a dedicated core, 7 out of 8 connections still pay cross-core mailbox hops on every read.
3. **Cross-Shard Atomic Lua (`DECR KEYS[1]; INCR KEYS[2]`)**: Two keys live on different cores, yet the script must execute atomically without deadlocking under reverse-order concurrency.
4. **Mixed 80% `MGET` / 20% `MSET` Pipelines**: A global optimistic write epoch works brilliantly for 100% `MGET` or 100% `MSET`, and collapses catastrophically the moment reads and writes run concurrently.

This chapter walks through how we profiled, redesigned, and benchmarked all four on 8 physical cores (AMD EPYC 7B13, server pinned to cores `8-15`, clients to `0-7`) against **Valkey 8.1.9** (`--io-threads 8`) and **Dragonfly v1.39.0** (`--proactor_threads=8`).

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
