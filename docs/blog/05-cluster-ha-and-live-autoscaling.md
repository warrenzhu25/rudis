> **Language:** **English** | [中文](zh-CN/05-cluster-ha-and-live-autoscaling.md)

# Part 5: Built-in Sentinel HA, Atomic Slot Migration, and 250 ms Live Cluster Autoscaling

*Part 5 of [How Rudis Works Internally](README.md).*

Running a single master with two replicas (**1M+2R**) in production on Redis or Valkey carries an operational tax every SRE knows well: you either deploy **three separate Redis Sentinel daemons** (Redis's external monitoring processes that watch a master and promote a replica if it fails) alongside your three data nodes—doubling process count, config syntax, monitoring surfaces, and TLS certificate rotations—or you deploy a **6-node Redis Cluster** (3 masters + 3 replicas), because Redis Cluster only lets slot-holding masters vote in failover elections.

And once you *do* run a sharded cluster, live elasticity becomes the next bottleneck. Traffic spikes demand horizontal **Scale-Out (`3M → 4M`, 3 masters to 4 masters)**, off-peak hours demand **Scale-In (`4M → 3M`)**, yet legacy per-key `MIGRATE` takes tens of seconds per 25 MB, breaks multi-key commands with `-TRYAGAIN`, and triggers `ASK` redirect storms.

This fifth part of the series covers Rudis's cluster and HA stack across five stages:

1. **Background:** Redis Cluster primitives from first principles, why 1M+2R traditionally requires Sentinel, and why legacy `MIGRATE` hurts live autoscaling.
2. **Architecture:** Zero-Sentinel 1M+2R HA (`cluster-replica-votes yes`, a config flag that lets replicas vote when fewer than 3 masters exist), minority-partition `CLUSTERDOWN` fencing, and forkless stepped-CoW Atomic Slot Migration (ASM).
3. **Bottlenecks & Optimizations:** Cutting ASM `PING` stalls from `2.40 s` to `<0.50 s`, tuning `250 µs / 128 KiB` cooperative pacing, and eliminating synchronous `fsync()` (forcing buffered writes to physical disk) from the slot handoff window.
4. **Deep Engineering Lessons:** Crash-safe `nodes.conf` durability without stalling `io_uring`, and cooperative pacing + 64 MiB backpressure in stepped CoW migration.
5. **Benchmarks:** 3-round HA `SIGKILL` chaos (`3.42 s` **RTO** — Recovery Time Objective, the time from master crash until a new master accepts writes — with 0 lost **`WAIT 1`** writes, where each write blocks until acknowledged by at least 1 replica) and 3-way live autoscaling (`0.24 s` Scale-Out, **3.66×** Dragonfly / **107×** Valkey; `0.23 s` Scale-In, **1.36×** Dragonfly / **360×** Valkey).

---

## 1. Background: Redis Cluster Primitives & Legacy Resharding Pain

### Redis Cluster in Four Moving Parts

Redis Cluster operates without external coordinators like ZooKeeper or etcd by combining four mechanisms:

1. **16,384 hash slots & hash tags:** Redis Cluster divides the keyspace into 16,384 fixed logical partitions called **hash slots**; every key maps to `slot = CRC16(key) mod 16384`. If a key contains curly braces (`user:{42}:profile`, `user:{42}:cart`), only the substring inside the first `{...}` is hashed, pinning related keys to one slot for atomic multi-key commands.
2. **Gossip (`PING`/`PONG`, `PFAIL` → `FAIL`):** Nodes exchange binary heartbeats over the cluster bus (`client_port + 10000`). A peer silent past `cluster-node-timeout` becomes subjectively `PFAIL`; once a majority of voting nodes agree, it is promoted to objective `FAIL` and broadcast cluster-wide.
3. **Epochs & offset-ranked voting:** Monotonic logical clocks (`currentEpoch`, `configEpoch`) order topology changes. When a master enters `FAIL`, replicas bump `currentEpoch` and broadcast `FAILOVER_AUTH_REQUEST`; voters cast at most one vote per epoch, favoring the highest replication offset.
4. **`MOVED` vs. `ASK` redirections:**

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

### Why 1M+2R Needed Sentinel — And Why Legacy `MIGRATE` Stalls

In standard Redis Cluster, **only slot-holding masters vote**. With 1 master and 2 replicas, losing the master leaves 0 voters—so the two surviving replicas can never form a **quorum** (the strict majority of voting nodes required to approve a failover). That single rule forced single-shard teams to run 3 external Sentinel processes.

Meanwhile, classic Redis Cluster resharding (`CLUSTER SETSLOT MIGRATING/IMPORTING` + `MIGRATE`) moves keys one by one:
- **Per-key round trips & event-loop stalls** on large keys, taking tens of seconds even for 25 MB.
- **Broken multi-key commands (`-TRYAGAIN`)** whenever a slot's keys are split across source and destination.
- **`ASK` redirect storms** for every migrated key until the slot completes.

Redis 8.4 introduced **Atomic Slot Migration (ASM)** (`CLUSTER MIGRATION IMPORT/CANCEL/STATUS`) to transfer entire slot ranges atomically: snapshot the migrating slots, stream live delta writes, briefly pause writes at handoff, and flip ownership cleanly with zero half-migrated slots.

---

## 2. Architecture: Zero-Sentinel HA & Stepped-CoW ASM

### Zero-Sentinel 1M+2R High Availability (`src/cluster.rs`)

Start three Rudis nodes with `--cluster-enabled yes --cluster-replica-votes yes`, assign slots `0..16383` to `n0`, and point `n1` and `n2` at `n0` via `CLUSTER REPLICATE` (or `scripts/setup_ha.sh`). No Sentinel daemon runs anywhere, yet the three nodes form a self-healing, Sentinel-API-compatible HA group (`SENTINEL MASTERS`, `SENTINEL REPLICAS`, `SENTINEL GET-MASTER-ADDR-BY-NAME`, `+switch-master` Pub/Sub, and HTTP `/readyz/master`).

The entire mechanism hinges on one predicate (`ClusterHub::replicas_vote`, Rudis's cluster-state check in `src/cluster.rs`):

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

When `cluster-replica-votes` is enabled **and fewer than 3 masters serve slots**, every node (master and replicas) votes, yielding a majority quorum of `3 / 2 + 1 = 2`. The moment you scale out to 3+ masters, `replicas_vote` automatically switches off and Rudis reverts to standard master-only Redis Cluster voting with zero config changes.

### Millisecond-by-Millisecond `SIGKILL` Failover & Split-Brain Fencing

```text
  t=0.00 s       t≈2.00 s           t≈2.50–3.20 s         t≈3.29 s             t≈3.38 s
  ────────       ────────           ─────────────         ────────             ────────
  n0 SIGKILL     n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 publishes
  TCP repl cut   pfail+me >= 2 ──►  offset-ranked vote    claims 0..16383      +switch-master
  PONG stops     FAIL <n0_id>       n1 wins (votes >= 2)  /readyz/master=200   Sentinel SDKs cut over
```

1. **`t = 0.00 s`:** `n0` is killed with `SIGKILL`; `n1` and `n2` lose replication TCP and gossip `PONG`s.
2. **`t ≈ 2.00 s`:** Past `cluster-node-timeout` (`2000 ms`), `n1` and `n2` mark `n0` `PFAIL`, reach quorum (`pfail_reports + me >= 2`), and broadcast `FAIL <n0_id>`.
3. **`t ≈ 2.50–3.20 s`:** Replicas bump `current_epoch` and run an offset-ranked election; the most up-to-date replica wins `votes >= 2`.
4. **`t ≈ 3.29 s`:** The winner (`n1`) promotes itself to master (`repl.make_master()`), claims slots `0..16383`, broadcasts `FAILOVER_ANNOUNCE`, flips the HTTP readiness probe `/readyz/master` from `503` → `200`, and updates `SENTINEL GET-MASTER-ADDR-BY-NAME`.
5. **`t ≈ 3.38 s`:** Shard 0's 100 ms loop drains queued failover events and publishes `+switch-master`, cutting over Sentinel SDKs immediately.
6. **Automatic rejoin (`0.16–0.53 s`):** When `n0` returns, it observes `n1`'s higher `config_epoch`, automatically demotes itself to follow `n1`, and flips `/readyz/replica` to `200`.

**Minority-partition fencing (`update_cluster_state`, Rudis's cluster-health evaluator):** A **split-brain**—a network partition that isolates a live master while the majority promotes a new one—is far more dangerous than `SIGKILL`. Whenever a slot-serving master observes `reachable_voters < total_voters / 2 + 1` (`1 < 2` in 1M+2R), it immediately marks the cluster down, rejects all writes with `-CLUSTERDOWN`, and flips `/readyz/master` to `503`. When the partition heals, it remains fenced for `rejoin_delay = node_timeout.clamp(500, 5000)` ms so it learns the new master's epoch and demotes cleanly before accepting commands.

### Forkless Stepped-CoW Atomic Slot Migration

Because Rudis never calls `fork()`, ASM reuses the userspace key-level CoW snapshot engine (`AofImage`) from [Part 4](04-persistence-replication-and-zero-downtime-migration.md):

```text
  Source Node (N Shards)                                  Destination Node
  ──────────────────────                                  ────────────────
  1. Stepped CoW Snapshot (250 µs / 128 KiB slices,
     interleaved with normal client commands) ─────────►  Bulk RESTORE stream
     [64 MiB backpressure cap prevents source OOM]        (yields every 32 applied cmds)
  2. Live write to not-yet-dumped key:
     dump pre-image first + append write to delta buf ──► Ordered delta stream
  3. Brief write pause at tail (0 fsync in window!) ────► Atomic slot handoff
                                                          (0 torn multi-key ops!)
```

---

## 3. Bottlenecks & Optimizations

### From 2.40 s Stalls to <0.50 s via Stepped CoW

Our very first ASM prototype serialized all migrating slots in one synchronous pass. It was atomic, but on **100K × 1 KB** keys it stalled `PING` on the source shard for **2.40 s** (~5 s/GB). Rewriting ASM on top of stepped userspace CoW (`AofImage`) dropped the worst `PING` latency below **0.50 s** (even in debug builds) while preserving exact-once concurrent `INCR`s.

### Removing Two Hidden Bottlenecks in Live Autoscaling (`3M → 4M → 3M`)

When we ran our first 3-way online autoscaling benchmark (`scripts/benchmark_autoscaling.py`), Rudis already beat Valkey by ~93× on Scale-Out (`0.27 s` vs. `25.2 s`), yet profiling revealed two clear latency bottlenecks:

1. **Coarse snapshot slices (`1 ms / 1 MB`):** The per-shard snapshot step (`migration_image_step` in `src/shard.rs`) held the `io_uring` loop for up to `1 ms` / `1 MB` per step, pushing foreground client p99 to `8.87–12.6 ms`.
2. **Synchronous `fsync()` inside the write-pause window:** Both `take_slots()` on the destination (which claims the migrated slots) and `DONE` on the source invoked synchronous `save_config()`—two `sync_all()` disk flushes burning **40–50 ms** right while client writes were paused!

The fix across `src/shard.rs`, `src/asm.rs`, and `src/cluster.rs`:
- **Fine-grained ASM pacing:** Reduced each snapshot step's budget to **`250 µs` / `128 KiB`** (`ASM_SAVE_STEP` / `ASM_IMAGE_PIECE_BYTES`, 4× finer cooperative yielding on sender and receiver, yielding every 32 applied commands on the destination).
- **Coalescing async persistence (`save_config_async()`):** `take_slots()` and `DONE` unpause client writes immediately and hand off `nodes.conf` persistence to a single coalescing background worker—**zero `fsync()` on the `io_uring` thread**.
- **Low-latency handoff & 3-way Scale-In:** `8 × yield_now()` spin-yield before `100 µs` sleep in the handoff drain loop, plus 3-way concurrent Scale-In drain (`M3 → M0/M1/M2`).

Scale-Out dropped from `0.27 s` (`90.2 MB/s`, max `33.4 ms`) to **`0.24 s` (`103 MB/s`, max `24.0 ms`)**, and Scale-In cut in half from `0.51 s` (`48.0 MB/s`, max `38.9 ms`) to **`0.23 s` (`108 MB/s`, max `18.5 ms`)**.

---

## 4. Deep Engineering Lessons

### Lesson 1: Crash-Safe `nodes.conf` Persistence Without Stalling `io_uring`

`nodes.conf` stores a node's durable cluster identity (`currentEpoch`, `configEpoch`, node IDs, replica links, and owned slot bitmaps). Our durability audit caught a subtle power-loss hazard in `src/cluster.rs`: writing `nodes.conf` via `std::fs::write(&tmp)` followed immediately by `std::fs::rename(&tmp, &path)` without `file.sync_all()` or parent-directory `fsync`. On `ext4` and `xfs` with delayed allocation, a power cut right after `rename` can persist the directory entry before data blocks reach disk, leaving a **0-byte `nodes.conf`** on reboot.

Replacing it with the crash-safe sequence—`write tmp → file.sync_all() → rename → sync_parent_dir()`—closed the power-loss hole, *but* calling that sequence synchronously inside `take_slots()` and `DONE` immediately injected 40–50 ms disk-flush stalls into ASM's write-pause window. The complete architectural answer is both halves together: **full `sync_all() + sync_parent_dir()` durability, decoupled onto a single coalescing background thread (`save_config_async()`)** so crash consistency never stalls the `io_uring` reactor.

### Lesson 2: Cooperative Pacing & Backpressure in Stepped CoW Migration

Even without `fork()`, a userspace snapshot iterator can still starve foreground clients or OOM the source node if left unpaced. Two invariants keep ASM predictable under load:
- **Sub-millisecond cooperative slices (`250 µs / 128 KiB`):** Bounding both CPU time and bytes per step ensures normal `GET`/`SET` coroutines share the `io_uring` event loop fairly, cutting max handoff spikes by up to 52%.
- **Hard 64 MiB sender backpressure cap:** The snapshot pipeline never buffers more than `64 MiB` ahead of destination acknowledgments, so a slow network link or overloaded destination can never exhaust source RAM.

---

## 5. Benchmarks & Trade-Offs

### Zero-Sentinel 1M+2R HA Chaos (`scripts/soak_ha.py`)

Three consecutive `SIGKILL` master kills (`cluster-node-timeout 2000`) under continuous `WAIT 1` committed writes:

```text
[Round 1] killed n0 -> elected n1 | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1 -> elected n2 | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2 -> elected n1 | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42 s max=3.54 s
```

### 3-Way Live Cluster Autoscaling (`3M → 4M → 3M`, Historical: Dragonfly v1.39 & Valkey 8.1.9)

Measured on a **32-physical-core Linux VM** (masters pinned to cores `[8-15]`, replicas `[16-23]` in HA mode, clients `[0-7]`; dataset `100K × 1 KB` keys, migrating **4,096 slots / 24.9K keys / 24.4 MB** under continuous 50:50 `SET`/`GET` traffic; full report in [`docs/benchmarks/autoscaling.md`](../benchmarks/autoscaling.md)). All four runs completed with **0 missing keys** and **0 errors**.

#### Scale-Out (`3M → 4M`, 4,096 slots / 24.4 MB)

| Engine | Duration (s) | Bandwidth (MB/s) | Retention (%) | P99 (ms) | Max Spike (ms) | Gain vs. Valkey |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9 (`MIGRATE`) | 25.2 | 1.0 | 56.7 | 15.4 | 31.0 | 1.00× |
| Dragonfly v1.39 (`DFLYCLUSTER`) | 0.87 | 28.1 | **86.8** | **3.99** | 53.2 | 29.0× |
| Rudis 0.1.0 (Before) | 0.27 | 90.2 | 76.2 | 8.87 | 33.4 | 93.3× |
| **Rudis 0.1.0 (After)** | **0.24** | **103** | 79.7 | 8.05 | **24.0** | **107×** |

#### Scale-In (`4M → 3M`, 4,096 slots / 24.4 MB) & 4M Steady State

| Engine | Duration (s) | Bandwidth (MB/s) | Retention (%) | P99 (ms) | Max Spike (ms) | 4M Steady (ops/s) | Gain vs. Valkey |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9 (`MIGRATE`) | 80.9 | 0.3 | 62.0 | 13.8 | 32.7 | 965K | 1.00× |
| Dragonfly v1.39 (`DFLYCLUSTER`) | 0.31 | 79.5 | 83.3 | **4.16** | 55.6 | 388K | 261× |
| Rudis 0.1.0 (Before) | 0.51 | 48.0 | 74.8 | 12.6 | 38.9 | 1.01M | 159× |
| **Rudis 0.1.0 (After)** | **0.23** | **108** | **83.4** | 8.18 | **18.5** | **981K** | **360×** |

- **vs. Dragonfly v1.39:** **3.66×** faster Scale-Out (`0.24 s` vs. `0.87 s`), **1.36×** faster Scale-In (`0.23 s` vs. `0.31 s`), **2.53×** higher 4M steady-state cluster throughput, and **2.22×–3.00×** lower max latency spikes.
- **vs. Valkey 8.1.9:** **107×** faster Scale-Out and **360×** faster Scale-In, with **+23.0 pp** higher retention and **−47.6%** lower p99 latency.
- **Honest trade-off:** Dragonfly sustains lower steady p99 during migration (`3.99–4.16 ms` vs. `8.05–8.18 ms`) by pacing slower (`28.1 MB/s` vs. `103 MB/s`), whereas Rudis completes migration **3.66×** sooner with far lower worst-case handoff spikes (`24.0 ms` vs. `53.2 ms`).

### Production HA & Multi-Core Autoscaling

| Topology (`4,096` slots / `24.4 MB`) | Phase | Duration (s) | Bandwidth (MB/s) | P99 (ms) | Steady (ops/s) | Missing Keys |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **HA (`3M+3R ↔ 4M+4R`)** | Scale-Out | **0.35** | 69.1 | 6.41 | 1.10M | 0 |
| **HA (`3M+3R ↔ 4M+4R`)** | Scale-In | **0.25** | 98.1 | —\* | 1.10M | 0 |
| **Multi-Core (`3M×4T ↔ 4M×4T`)** | Scale-Out | **0.17** | 147 | 7.51 | 1.64M | 0 |
| **Multi-Core (`3M×4T ↔ 4M×4T`)** | Scale-In | **0.16** | 153 | 6.40 | 1.64M | 0 |

> \* HA Scale-Out retained **82.0%** foreground throughput; HA Scale-In max spike was **26.0 ms**; Multi-Core (`12 → 16` cores) migrated at **150K–156K keys/s**; 0 missing keys verified across both masters and replicas.

### Reproduce Yourself

```bash
cargo build --release
# 3-way live autoscaling benchmark (Rudis vs. Dragonfly vs. Valkey)
python3 scripts/benchmark_autoscaling.py
# Zero-Sentinel 1M+2R HA chaos test (3 rounds SIGKILL + WAIT 1 verification)
python3 scripts/soak_ha.py
```

---

*Previous: [Part 4: Forkless Persistence, Dual-Channel Replication, and Zero-Downtime Migration](04-persistence-replication-and-zero-downtime-migration.md) | Next: [Part 6: Taming Skew, 1.19M tx/s Striped Transactions, and Per-Core Lock-Free Lua](06-taming-skew-transactions-and-lua-sandbox.md) | [Series Index](README.md)*
