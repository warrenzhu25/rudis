> **Language:** **English** | [中文](zh-CN/13-chaos-engineering-gray-failures-and-upstream-bug-mining.md)

# Part 13: Chaos Engineering, Cloud Gray-Failure Self-Healing, and Mining Upstream Production Bugs

*How we moved Rudis from "passes unit tests" to production-grade resilience: an 8-scenario live Cluster Chaos suite (36 s, 0 lost `WAIT 1` writes), three zero-config gray-failure protections for real cloud VMs, and the real bugs caught by mining Valkey/Dragonfly commits and CI.*

---

## 1. Two Complementary Paths to Production Readiness

Passing unit tests and Redis's 89 TCL suites proves **functional compatibility**. It does not prove that a database survives a noisy cloud VM at 3 AM. To close that gap systematically, we paired two orthogonal disciplines — tracking every finding as a GitHub Issue (`#9`–`#15`):

1. **Active Fault Injection (`scripts/chaos_cluster.py`)**: continuously inject hard failures (`SIGKILL`, `SIGSTOP` split-brain, mid-migration crashes) and gray failures (stalled replica TCP buffers, high-RTT WAN jitter) against a live 3M+3R cluster while verifying hard invariants on every write.
2. **Upstream Production Bug Mining**: systematically audit recent production bugfix and CVE commits from `valkey-stable` and `dragonfly-repo` to catch edge cases that real users already paid for in production — *before* Rudis users hit them.

---

## 2. The 8-Scenario Cluster Chaos Harness (`scripts/chaos_cluster.py`)

Every scenario runs against real release binaries (`target/release/rudis`), maintains a strict ledger of `SET` + `WAIT 1` acknowledged writes, and asserts three hard invariants after recovery:
- All **16,384 slots** covered with zero gaps and zero overlaps (`cluster_state:ok`),
- **100% of `WAIT 1` acknowledged writes** readable with exact values (0 lost, 0 corrupted),
- **Zero panics / `FATAL` / `SIGSEGV`** in any node log.

| # | Scenario | Fault Injected | Measured Result (Release) |
|---|---|---|---|
| **1** | Master `SIGKILL` Failover | `kill -9` on Master 0 mid-traffic | Replica 3 promoted in **3.65–3.95 s**; 450 acked keys, 0 lost |
| **2** | Split-Brain Freeze & Thaw | `SIGSTOP` Master 1 (8 s) → Replica 4 promotes → `SIGCONT` thaw | Old Master 1 cleanly demotes to `slave`; 600 acked keys, 0 lost |
| **3** | Live ASM Slot Migration | `CLUSTER MIGRATION IMPORT 10923 12922` under concurrent writes | 2,000 slots migrated in **0.38–0.42 s**; 750 acked keys, 0 lost |
| **3b** | Mid-ASM Target `SIGKILL` | Populate 4,000 keys in flight, `SIGKILL` importing Master 2 mid-ASM | Replica 5 promoted, 16,384 slots intact, 0 lost writes |
| **4** | Maxmemory Eviction Storm | Flood 16 MiB `allkeys-lru` node with 6,000 × 4 KiB values | Bounded memory (`evicted=2,508`), `AUTOTUNE ALERTS` active, 0 panics |
| **5** | Asymmetric Disconnect | `SIGSTOP` replica + `CLIENT KILL TYPE replica` + 100 gap writes → `SIGCONT` | **`PSYNC2 +CONTINUE`** partial resync in **0.25–0.41 s** (`sync_partial_ok 0→1`, `sync_full` unchanged) |
| **6** | Slow Replica Gray Failure | Healthy replica + stalled TCP replica under ≥85% master RAM | `AUTOTUNE` protect-master kicks **only** the slow replica in **0.20–0.40 s**; healthy replica untouched |
| **7** | High-RTT WAN Jitter Proxy | Zero-root Python `LatencyProxy` (80 ms ± 40 ms RTT) + mid-stream drop | Converges via `PSYNC2 +CONTINUE` in **0.41 s**; 80/80 keys intact, 0 panics |

The entire 8-scenario suite finishes in **36 seconds** with zero root privileges and runs nightly in `.github/workflows/extended.yml` (`cluster_chaos` job).

---

## 3. Zero-Config Cloud Gray-Failure Self-Healing

In cloud VMs, the most dangerous incidents are **gray failures**: the process is alive and heartbeats still pass, yet one degraded component silently poisons tail latency or pushes the master toward OOM.

We designed Rudis's gray-failure engine around four strict rules:
1. **Zero false positives** (hysteresis + multi-signal gating so transient bursts never trigger disconnects or migrations).
2. **Protect the master first** when a single slow peer threatens node stability.
3. **Zero manual configuration** (no new `CONFIG` knobs operators have to remember; reuses `maxmemory`, `client-output-buffer-limit`, and `autoconfig`'s permitted `cpuset`).
4. **Minimal complexity** — one debounced `WARN` alert and one surgical automatic safeguard per failure class, sampled once per second on shard 0's background tick (**zero hot-path overhead**).

### 3.1 Slow Replica Backpressure → Protect-Master (`f70f3f9`, Issue #12)
- **Telemetry:** `ReplicationHub::replica_health_snapshot()` samples the worst online replica's `obuf_pct` (against `client-output-buffer-limit replica`) and `ack_lag_secs`, exporting `rudis:metrics:repl_max_obuf_pct`, `rudis:metrics:repl_max_ack_lag_s`, and Prometheus gauges.
- **Alert (`SLOW_REPLICA`):** Fires after **5 consecutive seconds** of `obuf_pct >= 75%` or (`ack_lag >= 10s` and `obuf >= 1 MiB`).
- **Protect-Master Safeguard:** While master memory is healthy (`< 85%`), Rudis only warns — never prematurely kicks a replica. When master memory reaches **`>= 85%`** AND a slow replica stays backed up (`obuf_pct >= 70%` or `obuf >= 16 MiB && ack_lag >= 5s`) for **3 consecutive seconds**, Rudis calls `disconnect_replica(worst.id)` to disconnect **only that single slowest replica** (with a 30 s cooldown), immediately reclaiming its output buffer while keeping healthy replicas untouched.

### 3.2 Per-Core Hypervisor CPU Steal → Dynamic Core Avoidance (`7fef716`, Issue #13)
Because Rudis is thread-per-core (1 shard pinned to 1 CPU), a single noisy-neighbor core on a shared cloud VM spikes p99 latency on one shard while the other shards stay idle.
- **Telemetry:** Each shard registers its Linux kernel `tid` and pinned CPU at startup (`src/autoconfig.rs`). Once per second, `AUTOTUNE` parses per-CPU `steal` jiffies from `/proc/stat` (~5 µs) and exports `rudis_autotune_cpu_max_steal_pct`.
- **Alert & Avoidance (`NOISY_NEIGHBOR_CORE`):** After **5 s** of `steal >= 15%`, Rudis logs a warning naming the exact `shard_id` and `cpu_id`. At **`>= 20%` for 5 s**, if an unallocated spare core exists inside Rudis's permitted `cpuset` (excluding IRQ-reserved cores and other shards' cores) with `steal <= 5%` (at least 10% cleaner), Rudis migrates **only that shard** via `sched_setaffinity(2)` with a 60 s anti-ping-pong cooldown. If all cores are occupied, it warns without stealing another shard's core.

### 3.3 Slow Disk / AOF `fsync` & IO PSI → Automatic Degradation (`431df12`, Issue #14)
- **Telemetry:** Measures peak `file.sync_data()` duration in `src/aof.rs` (`take_max_aof_fsync_ms`) and samples Linux `/proc/pressure/io` (`some avg10` IO PSI).
- **Safeguard (`SLOW_DISK_IO`):** After **3 consecutive seconds** of `aof_fsync >= 100 ms` or `IO PSI >= 20%`, Rudis emits `SLOW_DISK_IO` and automatically enables `CONFIG SET no-appendfsync-on-rewrite yes` to shield foreground latency during AOF rewrites.

All three gray-failure signals are wired into `deploy/monitoring/prometheus-alerts.yaml`, the Helm `PrometheusRule`, and Panels 11–12 of `deploy/monitoring/grafana-dashboard.json` (`b143519`).

---

## 4. Real Bugs Caught by Upstream Commit Mining & CI

Auditing recent Valkey and Dragonfly production fixes paid off immediately:

| Upstream Reference | What We Found in Rudis | Fix & Commit |
|---|---|---|
| **Dragonfly #7913** (cascading replication resync) | **Real bug found in Rudis!** Our `PSYNC2` path called `attach_to_new_master()` + `finish_full_resync()`, but our new `DFLY FLOW` parallel replication path omitted both — leaving downstream sub-replicas (`M1 → R1 → R2`) with stale keys when `R1` switched to `M2`. | Added `attach_to_new_master()` + `finish_full_resync()` to both `DFLY FLOW` branches + `test_cascading_replication_upstream_switch_e2e` (`498dcb1`, **#11**). |
| **Valkey #4073** (corrupt stream shared NACK) | Rudis already rejected cross-consumer shared NACKs, but silently overwrote duplicate IDs within the *same* consumer's PEL and had an edge case for empty consumer names. | Added `claimed` set + duplicate consumer PEL rejection + unit test (`498dcb1`, **#11**). |
| **Dragonfly #7912** (Redis Stack module migration) | Encountering `TYPE_MODULE_2` or `OP_MODULE_AUX` aborted full RDB sync. | Added `CONFIG GET/SET rdb-skip-unsupported-modules yes|no` (default `no`) + `skip_module_2()` in both standard loader and `StreamingRdbDemuxer` (`447708a`, **#9**). |
| **Valkey `CVE-2026-25243` / #3920** & **Dragonfly #7931** | Audited `src/redis_rdb.rs`: Rudis already rejected overlong 5-byte zipmap lengths (`n < 254`), used bounds-checked Rust slices, and validated stream listpack `n > lp.len()` & `lp_count`. | Confirmed immune; no patch needed. |

And two **bonus production bugs caught by CI** while hardening the branch:
1. **`rebalance_slot_intra_node` empty-table `INCR` race (`4e85ccb`):** While moving a hot slot from shard 1 to shard 0, single-key `INCR` commands on shard 1 could run between `DrainSlotKeys` and `SetSlotOwner`, hitting an empty table and resetting a counter from `1973` back to `1`. Fixed with a microsecond cross-shard client pause barrier (`set_client_pause` + `sync_slot_tables` + RAII unpause) and defaulting `hot-slot-rebalance` to opt-in / high-load auto.
2. **`cross-shard-strict` pipeline fast-path bypass (`7425ba5`):** Multi-command pipelines took the squashed batch path in `client_loop.rs` without checking `cross_shard_strict()`. Adding `|| cross_shard_strict()` (a single relaxed atomic load) closed the bypass and turned both `staging` and `main` CI 5/5 green.

---

## 5. Limitations & How to Reproduce

- **Honest limitations:**
  - Per-core CPU steal avoidance (`#13`) can only migrate a shard when an unallocated clean core exists inside Rudis's permitted `cpuset`; if every permitted core is already occupied by a shard, Rudis alerts without stealing another shard's core.
  - Auto-enabling `no-appendfsync-on-rewrite yes` (`#14`) trades a slightly wider durability window during slow-disk AOF rewrites in exchange for keeping foreground p99 latency bounded.
  - Scenario 7's `LatencyProxy` tests realistic TCP RTT/jitter and mid-stream disconnects without requiring root `tc netem`; full kernel packet-reordering/ECN testing still requires `tc` on a privileged host.
- **Reproduce locally (no root required):**
  ```bash
  cargo build --release
  # Full 8-scenario live Cluster Chaos suite (~36 s)
  python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis
  # Unit & E2E tests for gray-failure safeguards and upstream bug audits
  cargo test --lib test_slow_replica_alert_and_master_protection
  cargo test --lib test_noisy_neighbor_steal_alert_and_core_avoidance
  cargo test --lib test_slow_disk_io_alert_and_auto_degradation
  cargo test --lib corrupt_stream_shared_and_duplicate_pel_rejected
  cargo test --lib rdb_skip_unsupported_modules_flag_controls_module2_and_aux
  cargo test --test e2e_replication test_slow_replica_protect_master_keeps_healthy_replica_e2e -- --exact
  cargo test --test e2e_replication test_cascading_replication_upstream_switch_e2e -- --exact
  ```

---

*Previous: [Part 12: Lua Without Global Locks, Streams, Native JSON, Probabilistic Structures, and Streaming RDB](12-lua-streams-json-and-probabilistic-internals.md) | [Series Index](README.md)*
