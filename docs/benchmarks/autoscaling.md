# Cluster Autoscaling Benchmark (`3M → 4M → 3M`) — Rudis vs. Dragonfly vs. Valkey

This benchmark measures end-to-end horizontal elasticity (online **Scale-Out** from 3 masters to 4 masters, and online **Scale-In** from 4 masters back to 3 masters) under continuous 50:50 read/write cluster traffic.

- **Reproducible script:** [`scripts/benchmark_autoscaling.py`](../../scripts/benchmark_autoscaling.py) (with hard watchdog hang detection via [`scripts/bench_watchdog.py`](../../scripts/bench_watchdog.py))
- **Raw JSON results:** [`docs/benchmarks/results/benchmark_autoscaling_results.json`](results/benchmark_autoscaling_results.json)

---

## Test Methodology

- **Hardware isolation:** Server nodes pinned to dedicated physical cores `[8-15]` (2 cores per node, 1 thread/node for clean 1-port-per-node Redis Cluster routing); load generators pinned to `[0-7]`.
- **Dataset:** `100,000 × 1 KB` keys (`~100 MB`) uniformly distributed across all 16,384 hash slots (`M0: 0..5460`, `M1: 5461..10922`, `M2: 10923..16383`).
- **Scale-Out (`3M → 4M`):** Join a fresh empty master `M3`, then migrate **4,096 slots (25% of the keyspace = 24,941 keys / 24.4 MB)** in parallel from `M0`, `M1`, and `M2` into `M3` (`0..1365`, `5461..6825`, `10923..12287`) while 12 cluster-aware client workers continuously run 50:50 `SET`/`GET` (1 KB). Verify `0` missing keys on `M3` and measure 4M steady-state `memtier_benchmark --cluster-mode` (`P=16`).
- **Scale-In (`4M → 3M`):** Drain all **4,096 slots (24,941 keys / 24.4 MB)** from `M3` back to `M0`/`M1`/`M2` under continuous 50:50 `SET`/`GET` traffic, shut down `M3`, and verify `0` missing keys across the 3 remaining masters.
- **Migration engines compared:**
  - **Rudis 0.1.0:** Native Atomic Slot Migration (`CLUSTER MIGRATION IMPORT`) with 3-way concurrent streaming snapshot (`250 µs / 128 KiB` paced steps) + live delta replication + atomic cutover.
  - **Dragonfly (`--cluster_mode=yes`):** Native `DFLYCLUSTER CONFIG` asynchronous slot migration.
  - **Valkey (`--cluster-enabled yes`):** Standard `CLUSTER SETSLOT IMPORTING/MIGRATING` + batched `MIGRATE ... REPLACE KEYS` (64 keys/batch, 3 concurrent source workers on Scale-Out).

---

## Results Summary

### 1. Online Scale-Out (`3M → 4M`, 4,096 slots / 24,941 keys / 24.4 MB)

| Engine | Migration Time | Migration Rate | Throughput Retention | Under-Load p50 / p99 / max | 4M Steady `memtier` (P16) | Missing / Errors |
| :--- | ---: | ---: | ---: | :---: | ---: | :---: |
| **Rudis 0.1.0 (ASM)** | **0.254 s** | **96.0 MB/s** (`98,311 keys/s`) | 81.5% | 1.07 ms / 7.27 ms / **29.82 ms** | 942,529 ops/s *(1.01M peak)* | **0 / 0** |
| **Dragonfly (`DFLYCLUSTER`)** | 0.868 s | 28.1 MB/s (`28,749 keys/s`) | **86.8%** | **0.97 ms / 3.99 ms** / 53.21 ms | 388,221 ops/s | 0 / 0 |
| **Valkey (`MIGRATE`)** | 25.247 s | 1.0 MB/s (`988 keys/s`) | 56.7% | 1.14 ms / 15.37 ms / 31.01 ms | 965,386 ops/s | 0 / 0 |

- **Rudis ASM vs. Dragonfly:** **`3.42×` faster** online scale-out (`0.254 s` vs. `0.868 s`), **`2.43×` higher** 4M steady-state cluster throughput (`942K–1.01M` vs. `388K ops/s`), and **44% lower max latency spike** (`29.82 ms` vs. `53.21 ms`).
- **Rudis ASM vs. Valkey:** **`99.4×` faster** online scale-out (`0.254 s` vs. `25.247 s`), **+24.8 pp higher** throughput retention (`81.5%` vs. `56.7%`), and **52.7% lower p99 latency** (`7.27 ms` vs. `15.37 ms`).

### 2. Online Scale-In (`4M → 3M`, 4,096 slots / 24,941 keys / 24.4 MB)

| Engine | Drain Time | Drain Rate | Throughput Retention | Under-Load p50 / p99 / max | Missing / Errors |
| :--- | ---: | ---: | ---: | :---: | :---: |
| **Rudis 0.1.0 (ASM)** | **0.275 s** | **88.7 MB/s** (`90,850 keys/s`) | 77.6% | 1.01 ms / 10.31 ms / **38.90 ms** | **0 / 0** |
| **Dragonfly (`DFLYCLUSTER`)** | 0.306 s | 79.5 MB/s (`81,425 keys/s`) | **83.3%** | **0.99 ms / 4.16 ms** / 55.59 ms | 0 / 0 |
| **Valkey (`MIGRATE`)** | 80.880 s | 0.3 MB/s (`308 keys/s`) | 62.0% | 0.95 ms / 13.80 ms / 32.65 ms | 0 / 0 |

- **Rudis ASM vs. Dragonfly:** **`11.3%` faster** online scale-in drain (`0.275 s` vs. `0.306 s`) with **30% lower max latency spike** (`38.90 ms` vs. `55.59 ms`).
- **Rudis ASM vs. Valkey:** **`294.1×` faster** online scale-in drain (`0.275 s` vs. `80.880 s`) with **+15.6 pp higher** throughput retention (`77.6%` vs. `62.0%`).

---

## Reproducing

```bash
# Run all 3 engines (Rudis + Dragonfly + Valkey) with 300s hard hang watchdog:
AUTOSCALE_TIMEOUT_S=300 python3 -u scripts/benchmark_autoscaling.py

# Or run a single engine:
AUTOSCALE_TIMEOUT_S=90 python3 -u scripts/benchmark_autoscaling.py rudis
```
