# Cluster Autoscaling Benchmark (`3M → 4M → 3M` & HA `3M+3R → 4M+4R`) — Rudis vs. Dragonfly vs. Valkey

This benchmark measures end-to-end horizontal elasticity (online **Scale-Out** and **Scale-In**) under continuous 50:50 read/write cluster traffic, covering both:
1. **3-Way Head-to-Head (`3M → 4M → 3M`):** Rudis 0.1.0 (ASM) vs. Dragonfly (`DFLYCLUSTER`) vs. Valkey (`MIGRATE`).
2. **Production HA Replication (`3M+3R → 4M+4R → 3M+3R`):** Rudis 0.1.0 with full master-replica replication active on every node, verifying `0` missing keys on both masters and replicas.

- **Reproducible script:** [`scripts/benchmark_autoscaling.py`](../../scripts/benchmark_autoscaling.py) (with hard watchdog hang detection via [`scripts/bench_watchdog.py`](../../scripts/bench_watchdog.py))
- **Raw JSON results:** [`docs/benchmarks/results/benchmark_autoscaling_results.json`](results/benchmark_autoscaling_results.json)

---

## Test Methodology

- **Hardware isolation:** Server masters pinned to dedicated physical cores `[8-15]` (replicas on `[16-23]` in HA mode); load generators pinned to `[0-7]`.
- **Dataset:** `100,000 × 1 KB` keys (`~100 MB`) uniformly distributed across all 16,384 hash slots (`M0: 0..5460`, `M1: 5461..10922`, `M2: 10923..16383`).
- **Scale-Out (`3M → 4M`):** Join a fresh empty master `M3` (plus replica `R3` in HA mode), then migrate **4,096 slots (25% of the keyspace = 24,941 keys / 24.4 MB)** in parallel from `M0`, `M1`, and `M2` into `M3` (`0..1365`, `5461..6825`, `10923..12287`) while 12 cluster-aware client workers continuously run 50:50 `SET`/`GET` (1 KB).
- **Scale-In (`4M → 3M`):** Drain all **4,096 slots (24,941 keys / 24.4 MB)** from `M3` back to `M0`/`M1`/`M2` under continuous 50:50 `SET`/`GET` traffic, shut down `M3` (and `R3` in HA mode), and verify `0` missing keys.
- **Migration engines compared:**
  - **Rudis 0.1.0:** Native Atomic Slot Migration (`CLUSTER MIGRATION IMPORT`) with 3-way concurrent streaming snapshots (`250 µs / 128 KiB` paced steps), live delta replication, and non-blocking coalescing `save_config_async()` cutover (zero synchronous `fsync` in the write-pause window).
  - **Dragonfly (`--cluster_mode=yes`):** Native `DFLYCLUSTER CONFIG` asynchronous slot migration.
  - **Valkey (`--cluster-enabled yes`):** Standard `CLUSTER SETSLOT IMPORTING/MIGRATING` + batched `MIGRATE ... REPLACE KEYS` (64 keys/batch).

---

## 1. 3-Way Head-to-Head (`3M → 4M → 3M`, 4,096 slots / 24,941 keys / 24.4 MB)

### Scale-Out (`3M → 4M`)

| Engine | Migration Time | Migration Rate | Throughput Retention | Under-Load p50 / p99 / p99.9 / max | 4M Steady `memtier` (P16) | Missing / Errors |
| :--- | ---: | ---: | ---: | :---: | ---: | :---: |
| **Rudis 0.1.0 (ASM)** | **0.237 s** | **102.9 MB/s** (`105,368 keys/s`) | 79.7% | 1.09 / 8.05 / 18.19 / **23.95 ms** | **981,069 ops/s** *(1.01M peak)* | **0 / 0** |
| **Dragonfly (`DFLYCLUSTER`)** | 0.868 s | 28.1 MB/s (`28,749 keys/s`) | **86.8%** | **0.97 / 3.99 / 11.92** / 53.21 ms | 388,221 ops/s | 0 / 0 |
| **Valkey (`MIGRATE`)** | 25.247 s | 1.0 MB/s (`988 keys/s`) | 56.7% | 1.14 / 15.37 / 19.79 / 31.01 ms | 965,386 ops/s | 0 / 0 |

- **Rudis ASM vs. Dragonfly:** **`3.66×` faster** online scale-out (`0.237 s` vs. `0.868 s`), **`2.53×` higher** 4M steady-state cluster throughput (`981K` vs. `388K ops/s`), and **`2.22×` lower** max latency spike (`23.95 ms` vs. `53.21 ms`).
- **Rudis ASM vs. Valkey:** **`106.5×` faster** online scale-out (`0.237 s` vs. `25.247 s`), **+23.0 pp higher** throughput retention (`79.7%` vs. `56.7%`), and **47.6% lower p99 latency** (`8.05 ms` vs. `15.37 ms`).

### Scale-In (`4M → 3M`)

| Engine | Drain Time | Drain Rate | Throughput Retention | Under-Load p50 / p99 / p99.9 / max | Missing / Errors |
| :--- | ---: | ---: | ---: | :---: | :---: |
| **Rudis 0.1.0 (ASM)** | **0.225 s** | **108.1 MB/s** (`110,669 keys/s`) | **83.4%** | **0.97** / 8.18 / **10.93 / 18.52 ms** | **0 / 0** |
| **Dragonfly (`DFLYCLUSTER`)** | 0.306 s | 79.5 MB/s (`81,425 keys/s`) | 83.3% | 0.99 / **4.16** / 52.05 / 55.59 ms | 0 / 0 |
| **Valkey (`MIGRATE`)** | 80.880 s | 0.3 MB/s (`308 keys/s`) | 62.0% | 0.95 / 13.80 / 17.45 / 32.65 ms | 0 / 0 |

- **Rudis ASM vs. Dragonfly:** **`1.36×` faster** online scale-in drain (`0.225 s` vs. `0.306 s`), higher throughput retention (`83.4%` vs. `83.3%`), **`4.76×` lower p99.9** (`10.93 ms` vs. `52.05 ms`), and **`3.00×` lower max latency** (`18.52 ms` vs. `55.59 ms`).
- **Rudis ASM vs. Valkey:** **`359.5×` faster** online scale-in drain (`0.225 s` vs. `80.880 s`) with **+21.4 pp higher** throughput retention.

---

## 2. Production HA Replication (`3M+3R → 4M+4R → 3M+3R`, Rudis 0.1.0)

Every master runs with a live attached replica (`R0..R3`). During Scale-Out, both `M3` and its replica `R3` join the cluster before migration begins; all 24,941 migrated keys replicate live to `R3` and are verified with `EXISTS` on both `M3` and `R3` (`READONLY`). During Scale-In, all drained keys replicate to `R0`/`R1`/`R2` and are verified on both masters and replicas.

| Phase | Duration | Rate | Retention | Under-Load p50 / p99 / p99.9 / max | Steady `memtier` (P16) | Missing (Masters / Replicas) | Errors |
| :--- | ---: | ---: | ---: | :---: | ---: | :---: | :---: |
| **3M+3R Steady** | — | — | 100% | 0.94 / 3.78 ms *(P=1 baseline)* | 1,083,522 ops/s | — | 0 |
| **HA Scale-Out (`3M3R→4M4R`)** | **0.353 s** *(join+repl 0.40 s)* | **69.1 MB/s** (`70,727 keys/s`) | **82.0%** | 1.05 / **6.41** / 18.00 / 42.90 ms | **1,100,140 ops/s** *(4M+4R)* | **0 / 0** | **0** |
| **HA Scale-In (`4M4R→3M3R`)** | **0.248 s** | **98.1 MB/s** (`100,504 keys/s`) | 74.0% | 1.05 / 9.43 / 15.62 / **26.00 ms** | — | **0 / 0** | **0** |

---

## 3. Multi-Core Nodes (`3M×4T → 4M×4T → 3M×4T`, 12 → 16 Physical Cores, Rudis 0.1.0)

Each master runs `--threads 4` on 4 dedicated physical cores (`M0: [8-11]`, `M1: [12-15]`, `M2: [16-19]`, `M3: [20-23]`), with parallel multi-shard ASM snapshot streaming across all 4 shards per node:

| Phase | Duration | Rate | Under-Load p50 / p99 / max | Steady `memtier` (P16, 64c) | Missing / Errors |
| :--- | ---: | ---: | :---: | ---: | :---: |
| **4T Scale-Out (`3M×4T→4M×4T`)** | **0.166 s** *(join 0.38 s)* | **146.5 MB/s** (`150,000 keys/s`) | 1.81 / **7.51** / **20.18 ms** | **1,643,513 ops/s** *(3M×4T)* | **0 / 0** |
| **4T Scale-In (`4M×4T→3M×4T`)** | **0.159 s** | **152.7 MB/s** (`156,382 keys/s`) | 1.68 / **6.40** / **18.45 ms** | 1,383,150 ops/s *(4M×4T)* | **0 / 0** |

---

## Reproducing

```bash
# Run all 3 engines (Rudis + Dragonfly + Valkey) with 300s hard hang watchdog:
AUTOSCALE_TIMEOUT_S=300 python3 -u scripts/benchmark_autoscaling.py

# Run Rudis production HA (3M+3R -> 4M+4R -> 3M+3R) with replica integrity check:
AUTOSCALE_TIMEOUT_S=90 python3 -u scripts/benchmark_autoscaling.py rudis-ha

# Run Rudis multi-core (3Mx4T -> 4Mx4T -> 3Mx4T, 12 -> 16 cores):
AUTOSCALE_TIMEOUT_S=90 python3 -u scripts/benchmark_autoscaling.py rudis-4t
```
