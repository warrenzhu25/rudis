> **Language:** **English** | [中文](zh-CN/12-testing-chaos-and-engineering-discipline.md)

# Part 12: Testing, Chaos Engineering, and Engineering Discipline

*Part 12 of [How Rudis Works Internally](README.md).*

Any in-memory database can produce a flattering 5-second `memtier_benchmark` (an open-source Redis/Memcached load generator) screenshot. The hard part of database engineering is earning the right to be trusted at 3 AM: proving that a `kill -9` never loses a `WAIT 1` acknowledged write, that a replica never silently diverges after an atomic slot migration or cascading upstream switch, that a hostile **RESP** (Redis Serialization Protocol) frame cannot panic or OOM a shard, and that a routine refactor didn't quietly regress `GET` CPU time by 8%.

In this part, we walk through Rudis's **5-layer verification pyramid**, our **8-scenario live Cluster Chaos harness**, the **deep reliability bugs caught via upstream commit mining and CI**, our `staging` → `ci_nightly.sh` → `main` promotion pipeline, and how we cut local CI from **85 min to 16–20 min** and multi-arch releases from **86.8 min to 6.53 min**.

---

## 1. Why Testing an `io_uring` Thread-per-Core Database Is Uniquely Hard

Traditional single-threaded Redis has one huge testing advantage: determinism. Every command runs to completion on a single event loop in strict arrival order. Once you move to a shared-nothing, thread-per-core engine on Linux `io_uring`, four distinct classes of bugs appear that ordinary unit tests cannot see:

1. **Wire-protocol and client-SDK edge cases:** Real production clients speak **RESP2 and RESP3** (versions 2 and 3 of Redis's TCP wire format; RESP3 adds native maps, sets, and typed nulls), pipeline arbitrary commands, cache cluster topology, and run Sentinel discovery state machines.
2. **Cross-shard concurrency and timing races:** Keys are partitioned across cores; multi-key commands, intra-node slot rebalancing, and cluster migrations hop across shard mailboxes without global locks.
3. **Crash-recovery and replication durability:** Fork-less snapshots, AOF rewrites, **`PSYNC2` / `DFLY FLOW`** (Redis's partial-resync protocol and Dragonfly's parallel multi-stream full-sync protocol), and **Atomic Slot Migration (ASM)** (moving hash slots between cluster nodes without dropping writes) rely on in-process state machines and deterministic mutation encoding. Bugs here only surface under `SIGKILL`, `SIGSTOP` split-brains, or `DEBUG DIGEST` comparisons.
4. **Silent performance regressions:** At millions of `ops/s`, a single accidental heap allocation or lock acquisition on the hot path shaves 5–10% off throughput without breaking a single functional assertion.

No single test suite catches all four failure modes. Rudis stacks **five complementary verification layers** plus an active chaos harness.

---

## 2. The 5-Layer Verification Pyramid

Before the table, four testing terms worth defining up front:
- **Miri:** Rust's interpreter for catching Undefined Behavior (such as invalid memory aliasing) in `unsafe` code.
- **TCL test suite:** Redis and Valkey's official Tcl-scripted integration test suite — the industry benchmark for wire-protocol compatibility.
- **Fuzzing:** Feeding thousands of randomized or malformed inputs into parsers to catch crashes, panics, or out-of-memory bugs.
- **Chaos soak:** Long-running continuous stress tests that inject faults over hours to surface slow memory leaks and rare race conditions.

| Layer | What Runs | Deep Bugs It Caught |
|---|---|---|
| **1. Rust Unit, Dual-Driver E2E & Miri** | 811 unit tests + cross-thread & E2E suites on both `io_uring` and `epoll` + Miri on `compact.rs`/`smallhash.rs` | UB/aliasing in `unsafe` packed layouts, `io_uring` vs. `epoll` cancellation edge cases |
| **2. 89 Unmodified Redis/Valkey TCL Suites** | Data types, Lua, Functions, **ACLs** (per-user command/key permissions), eviction, `WAITAOF`, RDB/AOF, `PSYNC2`, Cluster failover, ASM | 3.50 MiB/entry `slowlog` leak (`unit/lazyfree`), `SELECTDB` leaking into ASM streams, 1 ms deadline skew |
| **3. 7-SDK Compatibility Matrix** | `redis-py 8.1`, `go-redis v9.23`, `ioredis 5.6`, `node-redis 5.5`, `valkey-glide 1.3`, `jedis 5.2`, `lettuce 6.5` × 13 scenarios | `redis-py 8` RESP3 `%N` Sentinel discovery map mismatch, `slave_for` `READONLY` expectations |
| **4. Parser Fuzzing & 24/7 Cluster Soak** | `test_fuzz_parsers` (`RESP`, `RESTORE`, RDB/AOF, JSONPath, `FT.*`, cluster bus) + 6-node soak (`soak_cluster.py`) + 1M+2R HA soak (`soak_ha.py`) | `KNN 2^63` OOM pre-allocation bug, failover races, `DEBUG DIGEST` divergence & MB/h memory-leak checks |
| **5. Automated `memtier` / CPU A/B Gate** | `scripts/check_perf_regression.py` (interleaved A/B runner vs. `origin/main` in `--cpu` mode measuring `user + sys`) | Hot-path heap allocations, lock contention, `Vec` doubling slowdowns (resolves **2–3%** regressions) |

Two disciplines keep this pyramid honest:
- **`scripts/tcl_skips/` discipline:** Every skipped upstream TCL test lives in `scripts/tcl_skips/` (our version-controlled architectural skip list) with a comment explaining the **architectural** reason it does not apply (e.g., killing a forked `BGSAVE` child when Rudis has no `fork()`). A failing test for a supported feature is never skipped.
- **CPU-time A/B with explicit `INCONCLUSIVE` verdicts:** Raw throughput can swing 10–40% CV (coefficient of variation) on a shared dev host. Measuring server CPU time (`user + sys`) across **6–24 alternating rounds** (A→B, B→A) against a **5% regression threshold** cleanly isolates 2–3% regressions, and refuses to rubber-stamp noisy runs (`INCONCLUSIVE`).

---

## 3. Active Fault Injection: The 8-Scenario Cluster Chaos Harness (`scripts/chaos_cluster.py`)

Passing compatibility suites proves functional correctness; it does not prove survival under hard crashes and WAN partitions. `scripts/chaos_cluster.py` (our live fault-injection test runner) drives a 3M+3R cluster of release binaries (`target/release/rudis`), maintaining a strict ledger of `SET` + `WAIT 1` acknowledged writes and asserting three hard invariants after every fault:
- All **16,384 slots** covered with zero gaps or overlaps (`cluster_state:ok`),
- **100% of `WAIT 1` acknowledged writes** readable with exact values (**0 lost, 0 corrupted**),
- **Zero panics / `FATAL` / `SIGSEGV`** in any node log.

| # | Scenario | Fault Injected | Outcome | Recovery (s) | Lost |
|---|---|---|---|---:|---:|
| **1** | Master `SIGKILL` Failover | `kill -9` Master 0 (450 acked keys) | Replica 3 promoted | **3.65–3.95** | 0 |
| **2** | Split-Brain Freeze & Thaw | `SIGSTOP` Master 1 for 8 s → `SIGCONT` (600 acked keys) | Replica 4 promotes; old Master 1 demotes to `slave` | — | 0 |
| **3** | Live ASM Slot Migration | Migrate slots 10923–12922 under writes (750 acked keys) | 2,000 slots migrated live | **0.38–0.42** | 0 |
| **3b** | Mid-ASM Target `SIGKILL` | `SIGKILL` importing Master 2 (4,000 keys in flight) | Replica 5 promoted; 16,384 slots intact | — | 0 |
| **4** | Maxmemory Eviction Storm | Flood 16 MiB `allkeys-lru` node (6,000 × 4 KiB) | Bounded RAM (2,508 evicted); `AUTOTUNE` alert active | — | 0 |
| **5** | Asymmetric Disconnect | `SIGSTOP` + `CLIENT KILL replica` (100 gap writes) | `PSYNC2 +CONTINUE` partial resync (`sync_full` flat) | **0.25–0.41** | 0 |
| **6** | Slow Replica Gray Failure | Stalled TCP replica under `>= 85%` master RAM | Only slow replica kicked; healthy stays online | **0.20–0.40** | 0 |
| **7** | High-RTT WAN Jitter Proxy | Zero-root `LatencyProxy` (80 ms ± 40 ms) + drop (80 keys) | Converges via `PSYNC2 +CONTINUE` | **0.41** | 0 |

The entire 8-scenario suite completes in **36 s** with zero root privileges and runs nightly in `.github/workflows/extended.yml` (`cluster_chaos`).

---

## 4. Deep Reliability Lessons from Upstream Commit Mining & CI

Systematically auditing recent production bugfixes and CVEs from Valkey and Dragonfly — alongside our own CI — surfaced four deep architectural lessons:

1. **Cascading replication resync omission (`DFLY FLOW`, inspired by Dragonfly #7913):** Rudis's `PSYNC2` path called `attach_to_new_master()` and `finish_full_resync()`, but our parallel `DFLY FLOW` path omitted both — leaving downstream sub-replicas (`M1 → R1 → R2`) with stale keys when `R1` switched to `M2`. Fixed in both `DFLY FLOW` branches with a dedicated cascading failover E2E test (`test_cascading_replication_upstream_switch_e2e`).
2. **Corrupt stream PEL validation (inspired by Valkey #4073):** A Stream's **PEL** (Pending Entries List) tracks messages delivered to consumers but not yet acknowledged. While Rudis already rejected cross-consumer shared NACKs and was immune to Valkey `CVE-2026-25243` (thanks to bounds-checked Rust slices in `src/redis_rdb.rs`, Rudis's RDB binary snapshot loader), auditing stream loading revealed it silently overwrote duplicate entry IDs within the *same* consumer's PEL. Added strict duplicate PEL rejection + unit coverage.
3. **Intra-node slot rebalance `INCR` race:** While moving a hot slot from Shard 1 to Shard 0, single-key `INCR` commands on Shard 1 could execute between `DrainSlotKeys` and `SetSlotOwner`, hitting an empty table and resetting a counter from `1,973` back to `1`. Fixed with a microsecond cross-shard client pause barrier (`set_client_pause` + `sync_slot_tables` + RAII unpause).
4. **`cross-shard-strict` pipeline fast-path bypass:** Multi-command pipelines took the squashed batch path in `src/connection/client_loop.rs` (the per-connection TCP read/write loop) without checking `cross_shard_strict()`, allowing strict-mode multi-key operations to slip past the barrier. Adding a single relaxed atomic check closed the bypass without measurable overhead.

---

## 5. Promotion Pipeline, 85→16 Min Local CI, and 86.8→6.53 Min Multi-Arch Releases

| Pipeline | Before (min) | After (min) | Gain |
|---|---:|---:|---|
| Local full CI (`scripts/ci_local.sh`) | 85 | **16–20** | **4.3×–5.3× faster** |
| Multi-arch release (`.github/workflows/release.yml`) | 86.8 | **6.53** | **13.3× faster** |

Developers never push straight to `origin/main`. Every commit moves through an automated gate (`scripts/ci_local.sh` for local pre-push and parallel lanes, `scripts/ci_nightly.sh` for nightly promotion, and `scripts/soak_continuous.sh` for 24/7 cluster soak):

```text
  Developer Commit(s)
         │
         ▼
  1. Local Pre-Push Gate: scripts/ci_local.sh --pre-push
     Per-commit: cargo fmt, clippy (both feature sets), 811 unit tests (~1 min/commit)
         │
         ▼
  git push origin staging
         ├──────────────────────────────────────────┐
         ▼                                          ▼
  2a. Nightly Cron (scripts/ci_nightly.sh)    2b. GitHub Actions CI (.github/workflows/ci.yml)
      • Build once → 5 parallel lanes in            (must pass on exact same SHA)
        Linux net/PID namespaces (~16–20 min):
        [release io_uring] [coverage epoll]
        [tcl-core] [tcl-repl] [tcl-persist-cluster]
      • Interleaved CPU A/B gate (--perf-ab)
         └──────────────────┬───────────────────────┘
                            ▼
  3. Fast-Forward Promotion: git push origin <sha>:main
                            │
                            ▼
  4. 24/7 Continuous 6-Node Cluster Soak (scripts/soak_continuous.sh)
     Back-to-back 6 h segments pinned to dedicated physical cores
```

### Cutting Local CI from 85 min to 16–20 min (`scripts/ci_local.sh`)
- **Build-once fan-out in a `flock`-protected worktree (`target/ci-worktree`):** Compiles release binary, release E2E executables (scheduled longest-first), and `cargo-llvm-cov` coverage build once, then fans out **5 parallel lanes**.
- **Linux network + PID namespaces on disjoint physical cores:** Linux **namespaces** (`unshare`) give each parallel lane its own isolated `localhost` ports and process tree without root privileges. `netns()` (`unshare -rn`) isolates loopback ports for parallel Rust E2E binaries while keeping host PIDs distinct; `tcl_netns()` (`unshare -rnpf --mount-proc`) gives each TCL lane its own network and PID namespace so orphaned servers are reaped automatically on lane exit and cross-lane port collisions vanish.
- **Change-aware gating:** Docs-only commits skip heavy test lanes; `--perf-ab` triggers only when `src/` changes (`CI_FULL=1` overrides).

### Cutting Multi-Arch Releases from 86.8 min to 6.53 min (`.github/workflows/release.yml`)
**QEMU user-mode emulation** translates `ARM64` instructions on an `x86_64` CPU in software — making cross-compiled `linux/arm64` Rust builds an order of magnitude slower (**86.8 min** / 1 h 26 m 49 s). Switching to **native GitHub runners** (`ubuntu-22.04` for `x86_64` and native ARM64 `ubuntu-24.04-arm`) cut the entire release pipeline to **6.53 min** (6 m 32 s):

1. **`build` (parallel, ~4.33 min):** **Fat-LTO** (whole-program Link-Time Optimization across all crates) native builds for `x86_64` and `ARM64` + `.tar.gz` and `.sha256` assets.
2. **`docker-build` + `docker-merge` (~0.75 min cached) & `helm` (0.18 min):** Native multi-arch **OCI** (Open Container Initiative standard) manifest merge on `ghcr.io` and OCI Helm chart push.
3. **`smoke-e2e` (1.05 min):** Pulls the published container image, verifies non-root UID `1000`, `SET`/`GET`, and `/healthz`/`/readyz`/`/metrics`, then boots a live **`kind`** (Kubernetes IN Docker, a lightweight local K8s cluster) cluster, runs `helm install` in **3-Pod `mode=ha`**, force-deletes the primary (`kubectl delete pod rudis-ha-0 --grace-period=0 --force`), and asserts automatic promotion with **0 lost `WAIT 1` writes**.

---

## 6. Limitations and How to Reproduce

- **WAN chaos scope:** Scenario 7's `LatencyProxy` tests TCP RTT/jitter and mid-stream drops without root; kernel-level packet reordering and ECN testing still require `tc netem` on a privileged host.
- **24/7 soak isolation:** Continuous soak requires dedicating a disjoint group of physical cores so background traffic never contaminates local `--perf-ab` measurements.

```bash
# 1. Local pre-push gate (fmt, clippy, 811 unit tests, compile all targets)
bash scripts/ci_local.sh --pre-push origin/main HEAD

# 2. Full 8-scenario live Cluster Chaos suite (~36 s, no root required)
cargo build --release --bin rudis
python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis

# 3. Adversarial parser fuzzing
bash scripts/run_fuzz_tests.sh
```

---

*Previous: [Part 11: Cloud-Native Rudis — Zero-Dependency S3, Kubernetes Operator, and One-Command DX](11-cloud-native-s3-k8s-operator-and-dx.md) | Next: [Part 13: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants](13-contributing-guide-and-codebase-map.md) | [Series Index](README.md)*
