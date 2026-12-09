> **Language:** **English** | [中文](zh-CN/10-autotune-and-gray-failure-self-healing.md)

# Part 10: Self-Driving Operations — Hardware Auto-Configure, `AUTOTUNE`, and Cloud Gray-Failure Self-Healing

*Part 10 of [How Rudis Works Internally](README.md).*

Most in-memory databases ship with conservative single-core defaults (`maxmemory 0`, no CPU affinity, no NUMA awareness, no built-in telemetry) and assume a dedicated SRE team will hand-tune every host. On a modern multi-socket Linux VM or Kubernetes pod, that assumption breaks in two ways:

1. **Day-0 misconfiguration:** Placing two shard threads on sibling SMT hyper-threads halves throughput; pinning shard 0 onto the NIC's IRQ core spikes tail latency; ignoring cgroup v2 `memory.max` triggers silent OOM kills.
2. **Day-2 cloud gray failures:** The process is alive and `/healthz` returns `200 OK`, yet a stalled replica's output buffer quietly pushes the master toward OOM, a noisy-neighbor VM steals 30% of one shard's CPU, or a degraded EBS/PD volume stalls `fsync` for 200 ms.

Rudis embeds a **self-driving operational layer** directly into the binary — combining startup hardware auto-configuration (`src/autoconfig.rs`), built-in `TS.*` self-monitoring (`src/timeseries.rs`), closed-loop `AUTOTUNE` (`src/autotune.rs`), zero-overhead slow-query diagnosis (`src/slowlog.rs`), and three zero-config gray-failure safeguards.

---

## 1. Architecture: Zero Hot-Path Overhead by Construction

The non-negotiable rule for any self-monitoring or self-healing engine inside a sub-millisecond database is **zero overhead on the fast path**. Rudis enforces this by isolating every operational component off the request hot path:

```mermaid
flowchart LR
    BOOT["Startup Probe (src/autoconfig.rs)<br/>SMT / NUMA / /proc/interrupts / cgroup v1&v2"] --> PIN["Pin Shards to Physical Cores<br/>MPOL_PREFERRED + Reserve IRQ Cores"]
    TICK["Shard 0 1s Background Tick (src/autotune.rs)<br/>Ring Buffer (<512 KiB) + /proc/stat + IO PSI"] --> TS["Built-in TS.* Keys (src/timeseries.rs)<br/>+ Prometheus /metrics"]
    TICK --> LOOP["Closed-Loop AUTOTUNE<br/>off | observe | suggest | auto"]
    TICK --> GRAY["3 Gray-Failure Safeguards<br/>Slow Replica | CPU Steal | Slow Disk"]
    SLOW["Slow-Only Path (duration >= slowlog threshold)<br/>0 ns on Fast Commands"] --> DIAG["AUTOTUNE DIAGNOSE & REPORT JSON"]
```

Four design invariants govern the entire layer:
1. **Zero false positives:** Every alert and automatic action requires multi-second hysteresis and multi-signal gating so transient bursts never trigger disconnects or migrations.
2. **Protect the master first:** When a degraded peer or disk threatens node stability, Rudis sheds or degrades only the offending component.
3. **Zero manual configuration:** Gray-failure safeguards reuse existing limits (`maxmemory`, `client-output-buffer-limit`, and `autoconfig`'s permitted `cpuset`) rather than adding knobs operators must remember.
4. **Bounded memory:** Internal 1-second (3,600 samples = 1 h) and 1-minute downsampled (1,440 samples = 24 h) ring buffers occupy **< 512 KiB** total.

---

## 2. Startup Hardware Auto-Configure (`src/autoconfig.rs`)

Enabled by default (`--auto-configure`), Rudis probes the host and container topology before spawning shard threads and builds an explicit `AutoConfigPlan`:

| Probe | Source | Automatic Action |
|---|---|---|
| **Physical cores vs. SMT** | `/sys/devices/system/cpu/` topology + `sched_getaffinity` | Deduplicates SMT siblings and pins each shard strictly to a distinct physical core — never placing two shards on hyper-threads of the same core. |
| **NUMA locality** | Node topology masks | Prefers keeping all shards on a single NUMA node when enough physical cores fit, and applies `MPOL_PREFERRED` per shard to avoid remote-NUMA memory penalties. |
| **Network IRQ reservation** | `/proc/interrupts` | Identifies the busiest hardware/NIC IRQ cores and reserves them for OS and SoftIRQ processing instead of blindly pinning Shard 0 onto CPU 0. |
| **Container cgroup limits** | cgroup v1 & v2 (`cpu.max`, `memory.max`) | Computes `effective_memory = min(host_ram, cgroup_ram)` and derives a safe `maxmemory` budget with headroom for OS page cache, allocator fragmentation, and fork-less CoW. |
| **Kernel socket limits** | `/proc/sys/net/core/somaxconn`, `RLIMIT_NOFILE` | Configures `SO_INCOMING_CPU`, scales the TCP listen backlog, and warns or overrides unsafe `--threads` / `--maxmemory` combinations while always respecting explicit valid user flags. |

---

## 3. Built-In `TS.*` Self-Monitoring, Closed-Loop `AUTOTUNE`, and Zero-Overhead Diagnosis

### 3.1 Built-In `TS.*` Self-Metrics (`src/timeseries.rs`)
Operators shouldn't need to deploy Prometheus and Grafana just to answer *"what happened to hit ratio 10 minutes ago?"* Every second, Shard 0's background tick writes **10 live server metrics** (`rudis:metrics:ops_per_sec`, `mem_pressure_pct`, `evicted_per_sec`, `hit_ratio_pct`, `connected_clients`, `slowlog_delta`, `repl_max_obuf_pct`, `repl_max_ack_lag_s`, and more) directly into standard RedisTimeSeries keys (`TS.GET`, `TS.RANGE`, `TS.MGET`, `TS.MRANGE`, `TS.QUERYINDEX source=rudis`) while exporting the same gauges to Prometheus `/metrics`.

### 3.2 Closed-Loop `AUTOTUNE` (`src/autotune.rs`)
`AUTOTUNE` runs in one of four explicit safety levels — `off | observe | suggest | auto` (default `observe`) — with hysteresis, a **30 s cooldown**, automatic rollback if throughput or latency degrades, and a full audit log (`AUTOTUNE HISTORY`).

In `auto` mode, it safely adapts five runtime controls:
- **`hot-key-cache` & `hot-slot-rebalance`:** Engages skew protection only when hot-key/hot-slot imbalance persists.
- **`cross-shard-spin`:** Adapts mailbox spin thresholds to actual cross-shard traffic.
- **`string-compression`:** Automatically enables adaptive LZF compression when memory pressure reaches **`>= 80%`** of `maxmemory`.
- **`tiered-offload-threshold`:** Adjusts NVMe spill aggressiveness as RAM tightens.

### 3.3 Zero-Overhead `AUTOTUNE DIAGNOSE` & `AUTOTUNE REPORT`
Slow-query root-cause classification (`src/slowlog.rs` + `src/autotune.rs`) executes **strictly on the slow-only path** (`duration_us >= slowlog-log-slower-than`), adding **0 ns** to fast commands. Every slow entry is classified into a concrete root cause:

- `O_N_FULL_SCAN` (e.g., `KEYS *`, unbounded `HGETALL`/`SMEMBERS`)
- `LARGE_BATCH_OR_PAYLOAD`
- `LUA_SCRIPT_EXECUTION`
- `MULTI_KEY_CROSS_SHARD`
- `MEMORY_PRESSURE_EVICTION`
- `HIGH_CONCURRENCY_CONTENTION`
- `EVENT_LOOP_OR_OS_STALL`

Running `AUTOTUNE REPORT` returns a single structured JSON snapshot containing hardware topology, 60-second trends, active alerts, tuning history, and slow-query root-cause breakdowns — designed for human operators, dashboards, or automated triage agents.

---

## 4. Three Zero-Config Cloud Gray-Failure Safeguards

Sampled once per second on Shard 0's background tick, three surgical safeguards protect live nodes from the most common cloud VM gray failures:

### 4.1 Slow Replica Backpressure → Protect-Master
- **Telemetry:** `ReplicationHub::replica_health_snapshot()` tracks the worst online replica's `obuf_pct` (against `client-output-buffer-limit replica`) and `ack_lag_secs`, exporting `rudis:metrics:repl_max_obuf_pct` and `rudis:metrics:repl_max_ack_lag_s`.
- **Alert (`SLOW_REPLICA`):** Fires after **5 consecutive seconds** of `obuf_pct >= 75%` or (`ack_lag >= 10 s` and `obuf >= 1 MiB`).
- **Safeguard:** While master memory is healthy (`< 85%`), Rudis only warns — never prematurely disconnecting a replica. Once master memory reaches **`>= 85%`** AND the slowest replica remains backed up (`obuf_pct >= 70%` or `obuf >= 16 MiB && ack_lag >= 5 s`) for **3 consecutive seconds**, Rudis disconnects **only that single slowest replica** (with a **30 s cooldown**), immediately reclaiming its output buffer while keeping healthy replicas online.

### 4.2 Per-Core Hypervisor CPU Steal → Dynamic Core Avoidance
In a thread-per-core engine, one noisy-neighbor core on a shared cloud VM spikes p99 latency on a single shard while other shards sit idle.
- **Telemetry:** Each shard registers its Linux kernel `tid` and pinned CPU at startup. Once per second, `AUTOTUNE` parses per-CPU `steal` jiffies from `/proc/stat` (~5 µs) and exports `rudis_autotune_cpu_max_steal_pct`.
- **Alert & Avoidance (`NOISY_NEIGHBOR_CORE`):** After **5 s** of `steal >= 15%`, Rudis logs a warning naming the exact `shard_id` and `cpu_id`. At **`>= 20%` for 5 s**, if an unallocated spare core exists inside Rudis's permitted `cpuset` (excluding IRQ-reserved cores and other shards' cores) with `steal <= 5%` (at least 10% cleaner), Rudis migrates **only that shard** via `sched_setaffinity(2)` with a **60 s anti-ping-pong cooldown**.

### 4.3 Slow Disk / AOF `fsync` & IO PSI → Automatic Degradation
- **Telemetry:** Tracks peak `file.sync_data()` duration in `src/aof.rs` (`take_max_aof_fsync_ms`) alongside Linux `/proc/pressure/io` (`some avg10` IO PSI).
- **Safeguard (`SLOW_DISK_IO`):** After **3 consecutive seconds** of `aof_fsync >= 100 ms` or `IO PSI >= 20%`, Rudis emits `SLOW_DISK_IO` and automatically enables `CONFIG SET no-appendfsync-on-rewrite yes` to shield foreground p99 latency during AOF rewrites.

All three gray-failure signals are pre-wired into `deploy/monitoring/prometheus-alerts.yaml`, the Helm `PrometheusRule`, and Panels 11–12 of `deploy/monitoring/grafana-dashboard.json`.

---

## 5. Measured Results

### Adaptive LZF String Compression (`100,000 × ~1 KiB` JSON, 4 Threads, Release Build)

| Mode | `used_memory` | Process RSS | `SET 100K` | `GET 10K` |
|---|---:|---:|---:|---:|
| `string-compression no` (default) | 106 MiB | 134 MiB | 0.721 s | 46.2 ms |
| `string-compression yes` (or `auto` at `>= 80%` RAM) | **20.3 MiB (−80.8%)** | **47.8 MiB (−64.4%)** | 0.810 s | **49.9 ms** |

### Gray-Failure Safeguard Verification (Live Release Cluster)

| Safeguard | Injected Condition | Measured Reaction |
|---|---|---|
| **Slow-Replica Protect-Master** | Healthy replica + stalled TCP replica under `>= 85%` master RAM | Disconnects **only** the slow replica in **0.20–0.40 s**; healthy replica stays online |
| **Per-Core CPU Steal Avoidance** | Synthetic `>= 20%` steal for 5 s on one shard with clean spare core | Migrates only the affected shard via `sched_setaffinity(2)` with 60 s cooldown |
| **Slow-Disk IO Degradation** | `aof_fsync >= 100 ms` or IO PSI `>= 20%` for 3 s | Emits `SLOW_DISK_IO` and toggles `no-appendfsync-on-rewrite yes` automatically |

---

## 6. Trade-Offs, Limitations, and How to Reproduce

- **Adaptive LZF CPU cost:** Enabling `string-compression yes` adds **8–12% CPU** on `SET`/`GET` of compressible payloads — worth activating automatically under memory pressure (`>= 80%` RAM), unnecessary when RAM is plentiful.
- **CPU steal spare-core requirement:** Per-core steal avoidance can only migrate a shard when an unallocated clean core exists inside Rudis's permitted `cpuset`; if every permitted core already runs a shard, Rudis alerts without stealing another shard's core.
- **Slow-disk durability trade-off:** Auto-enabling `no-appendfsync-on-rewrite yes` slightly widens the crash-durability window during slow-disk AOF rewrites in exchange for keeping foreground tail latency bounded.

```bash
cargo build --release
# Verify the three gray-failure safeguards (unit + live E2E)
cargo test --lib test_slow_replica_alert_and_master_protection
cargo test --lib test_noisy_neighbor_steal_alert_and_core_avoidance
cargo test --lib test_slow_disk_io_alert_and_auto_degradation
cargo test --test e2e_replication test_slow_replica_protect_master_keeps_healthy_replica_e2e -- --exact
```

---

*Previous: [Part 9: Pub/Sub, Streams, and the Native Kafka Gateway](09-pubsub-streams-and-kafka-gateway.md) | Next: [Part 11: Cloud-Native Rudis — Zero-Dependency S3, K8s Operator, and One-Command DX](11-cloud-native-s3-k8s-operator-and-dx.md) | [Series Index](README.md)*
