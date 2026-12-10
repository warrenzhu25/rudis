> **Language:** **English** | [中文](zh-CN/06-taming-skew-transactions-and-lua-sandbox.md)

# Part 6: Taming Skew, 1.19M tx/s Striped Transactions, and Per-Core Lock-Free Lua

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

## 1. Background: Four Failure Modes of Shared-Nothing Engines

In a single-threaded engine like Redis or Valkey, cross-key atomicity is trivial—everything runs on one thread—at the cost of hitting a single-core CPU ceiling. A thread-per-core engine unlocks linear multi-core scaling, but introduces four structural hazards:

- **Lock convoys on multi-shard transactions:** With $N = 8$ shards and 2 shard locks per cross-shard script, Little's Law bounds concurrency to $\text{Throughput} \le N / (2 \times T_{\text{hold}})$. Every microsecond spent holding `s0` while waiting for `s1`—or waiting on `eventfd` + `io_uring_enter` wakeups—slashes peak throughput.
- **Hash-tag hot slots:** In Cluster mode, `{hot}:user_1 .. {hot}:user_100000` all map to one CRC16 slot (`6093`), saturating 1 core on CPU-heavy Lua while starving neighboring slots on that core.
- **Single-key fan-in:** Even with pipeline squashing, 100% reads on `hotkey:1` still bounce 7/8 of connections across core mailboxes.
- **Global epoch false conflicts:** Under 80% `MGET` / 20% `MSET` over 50K keys, a 10-key `MGET` and 10-key `MSET` overlap only **0.2%** of the time—yet a single global write-epoch counter (`XSHARD_EPOCH`) forces *every* `MGET` to fail its optimistic check and fall back to exclusive locks.

---

## 2. Architecture: Per-Core Lua, Lock-Free VLL, Skew Defenses, and Striped Transactions

### Per-Core Lock-Free Lua VMs & Sandbox Hardening (`src/scripting.rs`)

| Design Axis | Redis / Valkey | Dragonfly | Rudis (`src/scripting.rs`) |
| :--- | :--- | :--- | :--- |
| **Lua VM Ownership** | 1 global Lua 5.1 VM on the main thread | Per-shard VMs; multi-shard takes a global coordinator barrier | **1 private Lua 5.4 VM per shard core** (with Lua 5.1 compatibility shims; no global VM lock) |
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

- **~5 ns uncontended fast path (`ShardTxLock`, Rudis's per-shard transaction lock):** An `AtomicBool` fast path with a lock-free atomic handoff into a cancel-safe FIFO waiter queue only when contended—zero heap allocations and zero `io_uring` wakeups.
- **No-convoy 2-shard try-lock:** If `s0` succeeds and `s1` is busy, Rudis immediately **releases `s0`**, awaits `s1`, and retries `s0`. After 4 retries it falls back to strict ascending order (`s0 < s1 < ...`), guaranteeing zero deadlocks and zero starvation.
- **Uniform 8-core coordinator placement:** If the client's shard is in the transaction's shard set, it coordinates locally (zero cross-shard hop); otherwise `(s0 + s_last) % len` distributes coordination evenly across all cores.

### 2-Tier Auto Hot-Slot Sub-Sharding & Intra-Node Rebalancing

Reusing `Router::slot_owners` (the 16,384-entry slot-to-shard routing table synchronized across cores), scatter-gather `MGET`/`MSET`, and no-convoy VLL Lua, Rudis handles hot slots inside one node with zero client or Cluster topology changes:

```text
Normal Slot (99.9%)   : slot_owners[s] = shard_id        ──► 1 core, zero overhead
Tier 2 (Noisy Neigh.) : rebalance_slot_intra_node(s, id) ──► atomic key move to idle core
Tier 1 (Hot Slot)     : slot_owners[s] = SUBSHARDED_SLOT ──► full-key hash across ALL 8 cores!
                                                             (same-slot Lua stays atomic via VLL;
                                                              different-slot still returns -CROSSSLOT)
```

- **Zero-contention sampling:** Thread-local `[u64; 16384]` counters flush top slots every 100 ms.
- **Tier 1 (Auto Hot-Slot Sub-Sharding):** When a concrete slot genuinely saturates its core (`≥250K ops/s` and `≥50%` of its core's traffic), Shard 0 acquires `ShardTxLock`, drains its entries (preserving RDB encoding and millisecond TTLs), fans them across all cores by hashing the full raw key (ignoring `{...}`), and atomically marks the slot sub-sharded (`SUBSHARDED_SLOT`). Three guardrails prevent sub-sharding from hurting unfavorable workloads:
  1. **Single-key slot guard:** Slots with fewer than 2 keys are rolled back and never sub-sharded (1 key can only live on 1 core anyway).
  2. **Multi-key ratio guard:** Per-shard counters track `MGET`/`MSET` pressure per slot; if `≥10%` of a slot's ops are multi-key, Tier 1 skips sub-sharding so 1-hop same-tag `MGET`/`MSET` does not degrade into N-way cross-shard scatter-gather.
  3. **Strict co-location mode:** `--cross-shard-strict` disables Tier 1 completely to strictly preserve `{hash_tag}` single-shard atomicity.
- **Tier 2 (Noisy-Neighbor Rebalancer):** When `max_shard >= 1.5 × avg_shard` (`≥10.0K ops/s`), Shard 0 moves the hottest concrete slot off the busiest core to the least-loaded core. Controlled via `CONFIG GET/SET hot-slot-rebalance yes|no` (default `yes`).

> **Does sub-sharding increase cross-shard overhead?** For **single-key commands** (`GET/SET {hot}:123`), no: under `SO_REUSEPORT`, 7/8 (87.5%) of connections already land on non-owner cores, so sub-sharding keeps the cross-shard ratio at 87.5% while turning an 8→1 bottleneck into an 8→8 balanced fan-out. For **same-tag multi-key commands** (`MGET`/`MSET`/`EVAL`), yes—which is why the 10% multi-key guard and `--cross-shard-strict` exist.

### Per-Shard Coherent Hot-Key Shadow Cache (`src/hot_cache.rs`)

For single hot keys (`hotkey:1`), Rudis maintains a 64-bucket coherent shadow cache (`CONFIG GET/SET hot-key-cache yes|no`, default `yes`):

- **Zero cold-path overhead:** A global atomic flag (`HOT_KEY_CACHE_ANY`) starts `false` (~0.3 ns relaxed load on cold workloads).
- **1/64 remote-`GET` sampling:** After 16 sampled hits (~1,024 remote reads) on either pipelined or non-pipelined `GET`s, the key is promoted with a pre-encoded RESP bulk string (`$N\r\n<val>\r\n`).
- **Thread-private L1 copies + linearizable coherence:** Each shard stores a **thread-private deep copy** (`Bytes::copy_from_slice`) in its 64-slot `TLS_CACHE`—never sharing an `Arc` refcount with `HotEntry` or other cores, eliminating cross-core MESI cache-line ping-pong on reads—and validates freshness via a read-only load of the bucket's atomic epoch. `SET` updates the cached string in place and bumps the epoch before returning `+OK`; `DEL`/`INCR`/`EXPIRE`/`FLUSH`/eviction clear the bucket first.
- **Write-heavy auto-demotion + 5s cooldown:** Heavy `SET` bursts or any non-`SET` invalidation (`INCR`/`DEL`/`APPEND`) demotes the bucket and sets a 5-second cooldown against re-promotion, eliminating promote/evict thrashing. Keys with an active TTL are never promoted.

### Striped Key Seqlocks & Pipelined VLL Transactions (`src/connection/tx.rs`)

- **Key-striped epoch seqlocks (`KEY_STRIPES`):** Originally 1,024 stripes (later widened to **65,536 stripes**, 512 KiB, to eliminate birthday-paradox hash collisions), each packing an active-writer count in the top 16 bits and a monotonic write epoch in the low 48 bits. Disjoint `MGET`s and `MSET`s run 100% lock-free in parallel across all cores.
- **1,024-stripe key-level VLL locks (`KeyTxLocksGuard`) + pipelined transaction squashing (`try_execute_tx_pipeline_squashed`):** Per-shard cache-padded atomic counters eliminate 8-shard convoy contention, while clean pipelines of `≥2` `[MULTI, <GET/SET/INCRBY>, EXEC]` transactions acquire the union of key-stripe locks once in ascending order and dispatch all `K` transactions in **one single cross-shard RTT** (preserving per-shard FIFO read-your-own-write order).

---

## 3. Bottlenecks & Optimizations

1. **Cross-shard atomic Lua (`12.7K` → `89.0K ops/s`, `+7.00×`):** A 4-second `perf` capture on our Shard-0 coordinator showed only 2.0/8 cores active and ~45 µs `eventfd` lock/unlock wakeups. Moving through distributed VLL (`46.2K`) → lock-free `ShardTxLock` + uniform coordinator (`55.6K`) → no-convoy 2-shard try-lock reached **`89.0K ops/s`**, beating Dragonfly v1.39 (`82.4K ops/s`) by **+8.0%** while keeping single-shard Lua untouched at **`354K–378K ops/s`** (**2.19×–2.38×** Dragonfly).
2. **Mixed 80% `MGET` / 20% `MSET` (`50.9K` → `377K ops/s`, `+7.40×`):** The pipeline squasher (`src/connection/squash.rs`) previously disabled batching on 83.2% of mixed P=8 batches, while the global `XSHARD_EPOCH` forced nearly every `MGET` into 20 µs retry sleeps. Adding key-striped seqlocks + mixed-pipeline folding cut p50 latency from `4.77 ms` → **`0.50 ms`** and lifted throughput to **`377K ops/s`** (**1.73×** Valkey 8.1.9, **1.56×** Dragonfly v1.39).
3. **Pipelined cross-shard `MULTI/EXEC` (`1.19M tx/s`, `4.61×` Dragonfly):** `perf` on pipelined `MULTI/EXEC` (`P=4`, `P=16`) revealed **60% CPU idle waiting in the `io_uring` event loop** because each transaction awaited its own cross-shard RTT sequentially. Adding pipelined transaction squashing (`try_execute_tx_pipeline_squashed`) and fixing the parallel-execution gate (`can_parallel`) to bail only when memory is actually over `maxmemory` lifted `32c, P=4` to **`696K tx/s`** (**3.22×** Dragonfly) and `32c, P=16` to **`1.19M tx/s`** (**4.61×** Dragonfly).

---

## 4. Deep Engineering Lessons

### Lesson 1: Catching a 100%-Reproducible Pipelined `MSET` Torn-Read Bug Before Promotion

Running our full cross-shard atomicity E2E gate before nightly promotion caught a severe concurrency bug that never appeared in single-command tests:

- **Root cause:** Single-command `MSET` went through `router.mset_atomic()` (protected by `XShardKeyWriteGuard`, the key-stripe seqlock writer guard), whereas pipelined `[MSET, PING]` hit the write fast path in `src/connection/squash.rs` **without acquiring that guard**. Under concurrent `MGET`s, that omission produced **40%–99% torn reads** (`~6,000 / 13,000` reads observing half-applied `MSET`s).
- **Fix:** Kept 1-RTT `MSET` pipeline folding while holding per-batch write guards (`XShardKeyWriteGuard`) until remote shard batches finish flushing, added stripe-overlap checks against in-flight `MGET` snapshots, widened `KEY_STRIPES` from 1,024 to **65,536 stripes** (512 KiB) to eliminate birthday-paradox false conflicts, and sharded the lock-free writer counter per core.
- **Outcome:** Torn reads dropped from `~6,000 / 13,000` to **`0 / 13,000` (100% pass)** for both `MSET` and `EXEC`, with zero throughput regression.

### Lesson 2: Fast Paths Must Preserve Every Slow-Path Security & Routing Invariant

Two other pre-release catches reinforced the exact same engineering rule:
- **Parallel `EXEC` ACL bypass (`src/connection/tx.rs`):** Our security audit caught that the parallel transaction fast path (`can_parallel`) could bypass custom ACL restrictions on the `default` user; gating it on a relaxed `HAS_CUSTOM_ACL` check closed the bypass with zero overhead on default configs.
- **Multi-threaded Cluster fast-path routing (`88a413d`):** While building `scripts/benchmark_hot_slot.py`, our baseline immediately caught `GET`/`SET`/`INCREX` and `squash.rs` calling standalone hash-based shard routing instead of the cluster-aware `router.target_shard(key)` in single-port Cluster mode—causing 7/8 of connections to miss keys written on other cores. Every fast path must go through the exact same routing and security gates as the slow path.

---

## 5. Benchmarks & Trade-Offs

All benchmarks below were measured on a **32-physical-core Linux VM** (8 dedicated server cores `[8-15]`, 8 client cores `[0-7]`) as a historical comparison against **Valkey 8.1.9** (`--io-threads 8`) and **Dragonfly v1.39** (`--proactor_threads=8`). Below, `32c, P=16` means 32 concurrent client connections with a pipeline depth of 16 commands per batch.

### Pipelined Cross-Shard `MULTI/EXEC` Transactions (2 Disjoint Keys/tx, 8 Cores)

| Concurrency / Pipeline | Dragonfly v1.39 (tx/s) | **Rudis 0.1.0 (tx/s)** | Gain vs. Dragonfly |
| :--- | ---: | ---: | ---: |
| `1c, P=1` | 4.90K | **9.20K** | **1.88×** |
| `8c, P=1` | 50.0K | **124K** | **2.48×** |
| `32c, P=4` | 216K | **696K** | **3.22×** |
| `32c, P=16` | 258K | **1.19M** | **4.61×** |

### Cross-Shard Atomic Lua Progression (P=8, 2-Key `DECR+INCR`, 87.5% Cross-Shard, 8 Cores)

| Stage / Engine | Throughput (ops/s) | Gain vs. Baseline |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask coordinator | 12.7K | 1.00× |
| Rudis — Distributed VLL (mailbox lock) | 46.2K | 3.63× |
| Rudis — Lock-free `ShardTxLock` + uniform coordinator | 55.6K | 4.37× |
| **Rudis — No-convoy 2-shard try-lock (final)** | **89.0K** | **7.00×** |
| Dragonfly v1.39 (8 cores) | 82.4K | — |
| Valkey 8.1.9 (single-threaded engine) | 280K | — |

> Final Rudis beats 8-core Dragonfly v1.39 by **+8.0%** on arbitrary 2-key cross-shard Lua.

### Skew & Mixed-Pipeline Summary (8 Physical Cores)

Here `HOT-GET` reads keys pinned to one `{hot}` hash slot; `NOISY-NEIGHBOR` measures tail latency on an unrelated slot sharing that same core; and `HOT-LUA-1K` / `HOT-LUA-2K` run 1-key / 2-key atomic Lua scripts against the hot slot.

#### Throughput (ops/s)

| Workload | Rudis Baseline (ops/s) | **Rudis 0.1.0 (ops/s)** | Valkey 8.1.9 (ops/s) | Dragonfly v1.39 (ops/s) | Gain vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Hot-slot `GET` (`HOT-GET`, P16) | 4.10M | **3.87M** | 1.03M | 1.30M | **2.97×** |
| Hot-slot 1-key Lua (`HOT-LUA-1K`, P8) | 77.1K | **371K** | 327K | 223K | **1.67×** |
| Hot-slot 2-key Lua (`HOT-LUA-2K`, P8) | 64.4K | **86.5K** | 244K | 164K | 0.53× |
| Single hot key `100% GET` (P16) | 3.29M | **4.17M** | 1.06M | 911K | **4.58×** |
| Single hot key `95:5 GET:SET` (P16) | 3.34M | **4.01M** | 1.04M | 903K | **4.44×** |
| Mixed 80/20 `MGET`/`MSET` (P8) | 50.9K | **377K** | 218K | 241K | **1.56×** |

#### Latency (ms)

| Workload (Metric) | Rudis Baseline (ms) | **Rudis 0.1.0 (ms)** | Valkey 8.1.9 (ms) | Dragonfly v1.39 (ms) | Improvement vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Hot-slot `GET` (P99, P16) | 0.49 | **0.54** | 1.71 | 4.80 | **8.9×** |
| Noisy-neighbor slot (P99, P1) | 0.37 | **0.22** | 0.95 | 3.12 | **14.2×** |
| Single hot key `100% GET` (P99, P16) | 1.74 | **0.46** | 1.59 | 5.02 | **11×** |
| Single hot key `95:5 GET:SET` (P99, P16) | 1.71 | **0.55** | 1.63 | 5.12 | **9.3×** |
| Mixed 80/20 `MGET`/`MSET` (P50, P8) | 4.77 | **0.50** | 1.14 | 0.97 | **1.94×** |

- **Self-improvement vs. Rudis baseline:** `HOT-LUA-1K` jumped **+4.82×** (**+13.5%** vs. Valkey), `HOT-LUA-2K` rose **+34.3%** (strictly atomic across all 8 cores), `NOISY-NEIGHBOR` P99 dropped **−40.5%** (**4.3×** lower than Valkey), and mixed 80/20 `MGET`/`MSET` jumped **+7.40×** (**1.73×** Valkey).

### Adverse-Case & Saturation Crossover Benchmark (`ON` vs `OFF`, 8 Cores)

To verify that skew mitigations never hurt unfavorable workloads, `scripts/benchmark_hot_adverse.py` tests write-heavy hot keys, same-tag multi-key `MGET`/`MSET`, 1-key hot slots, and the single-core saturation crossover:

| Workload | Feature OFF (ops/s, P99) | Feature ON (ops/s, P99) | Delta | Takeaway |
| :--- | ---: | ---: | ---: | :--- |
| Single hot key `100% GET` (`64c, P=16`) | 4.14M (0.55 ms) | **4.21M** (0.56 ms) | **+1.8%** | Thread-private `Bytes` eliminated `−5.4%` `Arc` cache-line contention |
| Single hot key `50:50 SET:GET` (`64c, P=16`) | 3.00M (1.64 ms) | **3.00M** (1.66 ms) | **+0.0%** | Auto-demotion + 5s cooldown eliminates thrashing |
| Single hot key `50:50 INCR:GET` (`64c, P=16`) | 3.83M (0.67 ms) | **3.79M** (0.69 ms) | **−0.9%** | Non-`SET` cooldown cut regression from `−10.2%` to noise |
| Same-tag 10-key `MGET` (`64c, P=16`) | 923K (6.46 ms) | **946K** (6.27 ms) | **+2.6%** | Multi-key guard avoids 8-way scatter-gather regression |
| Same-tag 10-key `MSET` (`64c, P=16`) | 461K (13.4 ms) | **462K** (13.4 ms) | **+0.2%** | Zero multi-key write regression |
| 200-key hot-slot `GET` (`64c, P=16`, unsaturated) | **2.75M** (0.94 ms) | 2.65M (1.15 ms) | −3.8% | Below core saturation, 1-hop pipeline batching is slightly tighter |
| **200-key hot-slot `GET` (`128c, P=16`, saturated)** | 2.49M (4.08 ms) | **3.01M (2.08 ms)** | **+20.9% / −49% P99** | **Once 1 core saturates, sub-sharding lifts throughput & halves P99** |

### Honest Trade-Offs

- **Single-threaded Valkey still leads on arbitrary 2-key cross-shard Lua** (`280K ops/s` vs. Rudis `89.0K ops/s` and Dragonfly `82.4K ops/s`) because a single thread pays zero inter-core lock or remote-exec coordination. Where possible, colocate related Lua keys with `{hash_tags}` to unlock Rudis's `354K–378K ops/s` single-shard fast path.
- **Hot-slot sub-sharding has a single-core saturation crossover:** Under light concurrency where 1 core is not yet saturated, folding a `P=16` pipeline into 1 mailbox hop is slightly tighter than scattering across 8 cores; once 1 core saturates (`128c+`), sub-sharding delivers `+20.9%` throughput and cuts P99 latency in half.
- **Hot-key shadow cache excludes TTL keys** so reads can never race past lazy expiration; hot keys with TTLs continue using the normal owner-shard path.

### Reproduce Yourself

```bash
cargo build --release
# Hot-slot, single hot-key, cross-shard Lua & mixed MGET/MSET suite
python3 scripts/benchmark_hot_slot.py
# Adverse-case ON vs OFF suite (write-heavy, same-tag MGET/MSET, saturation crossover)
python3 scripts/benchmark_hot_adverse.py
# Cross-shard MSET & MULTI/EXEC torn-read E2E verification
cargo test --release --test e2e_transactions -- test_cross_shard_mget_sees_mset_and_exec_whole_e2e
```

---

*Previous: [Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling](05-cluster-ha-and-live-autoscaling.md) | Next: [Part 7: NVMe Tiering and AI KV-Cache](07-nvme-tiering-and-ai-kv-cache.md) | [Series Index](README.md)*
