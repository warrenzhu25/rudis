> **Language:** **English** | [中文](zh-CN/10-250ms-live-cluster-autoscaling-and-striped-transactions.md)

# Part 10: 250ms Live Cluster Autoscaling, 1,024-Stripe VLL Transactions, and Catching a Real Torn-Read Bug

*Previous: [Part 9: Taming Skew — Hot Slots, Single Hot Keys, Cross-Shard Lua, and Mixed `MGET`/`MSET`](09-taming-skew-hot-slots-hot-keys-and-cross-shard-atomicity.md) | [Series Index](README.md)*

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

*Next: [Series Index](README.md) | [Full Cluster Autoscaling Report](../benchmarks/autoscaling.md)*
