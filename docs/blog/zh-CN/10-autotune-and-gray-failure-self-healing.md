> **语言：** [English](../10-autotune-and-gray-failure-self-healing.md) | **中文**

# 第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈

*《[Rudis 内部原理](README.md)》系列第 10 篇。*

大多数内存数据库默认自带保守的单核配置（`maxmemory 0`、不绑核、不感知 NUMA、没有内置自监控），默认假设背后有一支专职 SRE 团队逐台调优。在现代多路 Linux 虚拟机或 Kubernetes Pod 上，这种假设会在两个阶段失效：

1. **Day-0 启动误配：** 把两个分片线程绑到同一物理核的 **SMT**（Simultaneous Multithreading，同步多线程/超线程，即两个逻辑核共享同一物理核的执行单元）兄弟线程上会让吞吐腰斩；把 Shard 0 盲绑到网卡 **IRQ**（硬件中断）核上会拉爆长尾延迟；忽略 Linux **cgroup v2** 的 `memory.max`（Docker/Kubernetes 施加的容器内存上限）会导致容器静默 OOM Kill。
2. **Day-2 云上灰故障：** 进程活着、`/healthz` 返回 `200 OK`，但一个卡死的 Replica 输出缓冲区正在把主节点拖向 OOM，或者同宿主机吵闹邻居抢走了单个分片 30% 的 CPU，又或者云盘抖动把 `fsync`（将数据刷入物理磁盘的系统调用）拖慢到 200 ms。

Rudis 直接在二进制中内嵌了一套**自动驾驶式运维层**——涵盖启动期硬件自动配置（`src/autoconfig.rs`，在拉起分片前探测宿主机与容器拓扑）、内置 `TS.*` 自监控（`src/timeseries.rs`，内置时序存储引擎）、闭环 `AUTOTUNE`（`src/autotune.rs`，后台自调优控制器）、零热路径开销慢查询根因诊断（`src/slowlog.rs`，慢命令记录与根因分类器），以及三大零配置云上灰故障保护机制。

---

## 1. 架构：从设计上保证零热路径开销

在亚毫秒级数据库内嵌入自监控与自愈系统，第一条铁律是**热路径零开销**。Rudis 通过将全部运维逻辑隔离到请求热路径之外来保证这一点：

```mermaid
flowchart LR
    BOOT["启动拓扑探测 (src/autoconfig.rs)<br/>SMT / NUMA / /proc/interrupts / cgroup v1&v2"] --> PIN["物理核隔离绑定<br/>MPOL_PREFERRED + 预留 IRQ 核"]
    TICK["Shard 0 1s 后台心跳 (src/autotune.rs)<br/>环形缓冲 (<512 KiB) + /proc/stat + IO PSI"] --> TS["内置 TS.* 指标键 (src/timeseries.rs)<br/>+ Prometheus /metrics"]
    TICK --> LOOP["闭环 AUTOTUNE<br/>off | observe | suggest | auto"]
    TICK --> GRAY["三大灰故障自愈保护<br/>慢副本 | CPU Steal | 慢磁盘"]
    SLOW["仅慢路径执行 (耗时 >= slowlog 阈值)<br/>快命令 0 ns 开销"] --> DIAG["AUTOTUNE DIAGNOSE 与 REPORT JSON"]
```

整套运维层遵循四条严格边界：
1. **零误判：** 所有告警与自动动作均采用多秒**迟滞（hysteresis）**（要求异常持续数秒而非单次毛刺才触发动作）与多信号联合门控，瞬时波动绝不会触发踢副本或迁核。
2. **保主优先：** 当单个慢副本或慢磁盘威胁节点稳定性时，只精准隔离或降级故障组件。
3. **零手工配置：** 灰故障保护直接复用现有配置（`maxmemory`、`client-output-buffer-limit` 与 `autoconfig` 允许的 `cpuset`——即操作系统或容器允许进程使用的 CPU 核集合），不新增运维负担。
4. **内存严格封顶：** 内部 1 秒粒度（3,600 点 = 1 小时）与 1 分钟降采样（1,440 点 = 24 小时）环形缓冲区总计 **< 512 KiB**。

---

## 2. 启动期硬件自动配置（`src/autoconfig.rs`）

Rudis 默认开启 `--auto-configure`，由 `src/autoconfig.rs` 在拉起分片线程前自动探测宿主机与容器硬件拓扑，生成 `AutoConfigPlan`（最终的绑核、NUMA 与内存预算方案）：

| 探测维度 | 数据来源 | 自动动作 |
|---|---|---|
| **物理核 vs. SMT 超线程** | `/sys/devices/system/cpu/` + `sched_getaffinity` | 去重 SMT 兄弟线程，严格将每个分片绑到独立物理核，绝不让两个分片共享同一物理核。 |
| **NUMA 亲和性** | NUMA 节点拓扑掩码 | 单 **NUMA**（Non-Uniform Memory Access，多路服务器中跨 CPU 节点访存比本地内存更慢）节点物理核充足时优先全部留在同一节点，并为每个分片设置 `MPOL_PREFERRED`（优先分配本地节点内存、不足时安全回退的 Linux 内存策略）。 |
| **网卡 IRQ 核预留** | `/proc/interrupts` | 识别硬件/网卡中断最繁忙的核心并预留给 OS 与 SoftIRQ（内核延迟网络包处理），不再盲目把 Shard 0 绑到 CPU 0。 |
| **容器 cgroup 限额** | cgroup v1 & v2（`cpu.max`、`memory.max`） | 计算 `effective_memory = min(host_ram, cgroup_ram)`，自动预留 OS 页缓存、分配器碎片与无 `fork()` CoW 余量后推导安全 `maxmemory`。 |
| **内核网络与句柄限制** | `/proc/sys/net/core/somaxconn`、`RLIMIT_NOFILE` | 启用 `SO_INCOMING_CPU`（将每条连接路由到已接收其网络包的同一 CPU 核）、自动匹配 TCP backlog，对不安全的 `--threads`/`--maxmemory` 组合告警或修正，同时始终尊重用户显式合法参数。 |

---

## 3. 内置 `TS.*` 自监控、闭环 `AUTOTUNE` 与零开销根因诊断

### 3.1 内置 `TS.*` 自监控指标（`src/timeseries.rs`）
运维人员不应为了查一句*“10 分钟前缓存命中率怎么掉的”*就必须先搭一套 Prometheus + Grafana。Shard 0 每秒后台心跳会把 **10 项核心实时指标**（`rudis:metrics:ops_per_sec`、`mem_pressure_pct`、`evicted_per_sec`、`hit_ratio_pct`、`connected_clients`、`slowlog_delta`、`repl_max_obuf_pct`、`repl_max_ack_lag_s` 等）写入标准 RedisTimeSeries 键（支持 `TS.GET`、`TS.RANGE`、`TS.MGET`、`TS.MRANGE`、`TS.QUERYINDEX source=rudis`），并同步暴露到 Prometheus `/metrics`。

### 3.2 闭环 `AUTOTUNE`（`src/autotune.rs`）
`AUTOTUNE` 提供四档安全模式——`off | observe | suggest | auto`（默认 `observe`），内置迟滞判断、**30 s 冷却期**、吞吐/延迟劣化自动回滚以及完整审计日志（`AUTOTUNE HISTORY`）。

在 `auto` 模式下，可安全动态调节五类运行时参数：
- **`hot-key-cache` 与 `hot-slot-rebalance`：** 仅在持续热点倾斜时自动介入。
- **`cross-shard-spin`：** 依据跨分片流量动态调整邮箱自旋阈值。
- **`string-compression`：** 当内存压力达到 `maxmemory` 的 **`>= 80%`** 时自动开启自适应 LZF 压缩。
- **`tiered-offload-threshold`：** 随内存水位自动调整 NVMe 溢出积极度。

### 3.3 零开销 `AUTOTUNE DIAGNOSE` 与 `AUTOTUNE REPORT`
`AUTOTUNE DIAGNOSE`（实时输出慢查询根因分类的命令）与 `AUTOTUNE REPORT`（一键导出结构化健康快照的命令）实现在 `src/slowlog.rs` + `src/autotune.rs` 中。分类逻辑**仅在慢路径执行**（`duration_us >= slowlog-log-slower-than`），对快命令 **0 ns 开销**。每条慢命令都会被归类到明确根因：

- `O_N_FULL_SCAN`（如 `KEYS *`、无界 `HGETALL`/`SMEMBERS`）
- `LARGE_BATCH_OR_PAYLOAD`
- `LUA_SCRIPT_EXECUTION`
- `MULTI_KEY_CROSS_SHARD`
- `MEMORY_PRESSURE_EVICTION`
- `HIGH_CONCURRENCY_CONTENTION`
- `EVENT_LOOP_OR_OS_STALL`

执行 `AUTOTUNE REPORT` 会返回单份结构化 JSON 快照，汇总硬件拓扑、60 秒趋势、活跃告警、调优历史与慢查询根因分布——既方便人工排障和面板展示，也天然适配自动化诊断 Agent。

---

## 4. 三大零配置云上灰故障自愈保护

以下三大精准保护机制全部挂载在 Shard 0 的 1 秒后台心跳中，热路径零开销：

### 4.1 慢副本背压 → 自动保主（Protect-Master）
- **遥测：** `ReplicationHub::replica_health_snapshot()`（复制中枢中汇总各在线副本健康状态的接口）采样最慢在线副本的 `obuf_pct`（相对 `client-output-buffer-limit replica` 的输出缓冲区占比）与 `ack_lag_secs`，导出 `rudis:metrics:repl_max_obuf_pct` 与 `rudis:metrics:repl_max_ack_lag_s`。
- **告警（`SLOW_REPLICA`）：** 连续 **5 秒**满足 `obuf_pct >= 75%` 或（`ack_lag >= 10 s` 且 `obuf >= 1 MiB`）时触发。
- **保护动作：** 主节点内存健康（`< 85%`）时仅告警、绝不误踢副本；一旦主节点内存达到 **`>= 85%`** 且最慢副本连续 **3 秒**积压（`obuf_pct >= 70%` 或 `obuf >= 16 MiB && ack_lag >= 5 s`），Rudis 仅断开**那一个最慢副本**（带 **30 s 冷却期**），立即释放输出缓冲区，同时保持所有健康副本在线。

### 4.2 单核云宿主机 CPU Steal → 动态核避让
**CPU Steal** 指云主机虚拟 CPU 因宿主机 Hypervisor 将物理核调度给其他租户虚拟机而被迫等待的时间比例。在 thread-per-core 引擎中，单个吵闹邻居核心会直接打爆某一个分片的 p99 延迟，而其他分片依然空闲。
- **遥测：** 每个分片启动时注册 Linux 内核 `tid`（线程 ID）与绑定核；`AUTOTUNE` 每秒解析 `/proc/stat` 中各核 `steal` jiffies（耗时约 5 µs）并导出 `rudis_autotune_cpu_max_steal_pct`。
- **告警与避让（`NOISY_NEIGHBOR_CORE`）：** 连续 **5 s** `steal >= 15%` 时输出带精确 `shard_id` 与 `cpu_id` 的告警；达到 **`>= 20%` 持续 5 s** 时，若 Rudis 允许的 `cpuset` 内存在未分配的干净空闲核（排除 IRQ 预留核与其他分片占用核，且 `steal <= 5%`、至少干净 10%），则通过 `sched_setaffinity(2)`（将线程重新绑定到指定 CPU 核的 Linux 系统调用）仅迁移该分片，并启用 **60 s 防乒乓冷却**。

### 4.3 慢磁盘 / AOF `fsync` 与 IO PSI → 自动降级
**Linux PSI**（Pressure Stall Information，通过 `/proc/pressure/io` 暴露）用于衡量任务因等待磁盘 I/O 而停顿的时间占比。
- **遥测：** 采集 `src/aof.rs`（Rudis 的 AOF 持久化日志写入模块）中 `file.sync_data()` 峰值耗时（`take_max_aof_fsync_ms`）与 Linux `/proc/pressure/io`（`some avg10` IO PSI）。
- **保护动作（`SLOW_DISK_IO`）：** 连续 **3 秒**满足 `aof_fsync >= 100 ms` 或 `IO PSI >= 20%` 时，触发 `SLOW_DISK_IO` 告警并自动开启 `CONFIG SET no-appendfsync-on-rewrite yes`，在 AOF 重写期间保护前台 p99 延迟。

三类灰故障指标均已预接入 `deploy/monitoring/prometheus-alerts.yaml`、Helm `PrometheusRule` 与 `deploy/monitoring/grafana-dashboard.json` 的 11–12 号面板。

---

## 5. 实测数据

### 自适应 LZF 字符串压缩（`100,000 × ~1 KiB` 真实 JSON，4 线程，Release 构建）

| 模式 | `used_memory` (MiB) | RSS (MiB) | `SET 100K` (s) | `GET 10K` (ms) | 提升 |
|---|---:|---:|---:|---:|---|
| `string-compression no`（默认） | 106 | 134 | 0.721 | 46.2 | 基线 |
| `string-compression yes`（`auto` `>= 80%` RAM 触发） | **20.3** | **47.8** | 0.810 | 49.9 | **内存 −80.8%，RSS −64.4%** |

### 灰故障自愈验证（Release 集群实测）

| 保护机制 | 注入故障 | 自动动作 | 响应耗时 (s) |
|---|---|---|---:|
| **慢副本保主** | 健康 + 卡死 TCP 副本，主节点内存 `>= 85%` | 仅断开慢副本；健康副本零影响 | **0.20–0.40** |
| **单核 CPU Steal 避让** | 单分片 `>= 20%` steal，存在干净空闲核 | 通过 `sched_setaffinity(2)` 迁核（60 s 冷却） | **5.0** |
| **慢磁盘自动降级** | `aof_fsync >= 100 ms` 或 IO PSI `>= 20%` | 触发 `SLOW_DISK_IO`；开启 `no-appendfsync-on-rewrite yes` | **3.0** |

---

## 6. 权衡取舍、局限与复现方式

- **自适应 LZF 的 CPU 代价：** 开启 `string-compression yes` 会对可压缩负载的 `SET`/`GET` 增加约 **8–12% CPU** 开销——在内存吃紧（`>= 80%`）时性价比极高，内存充裕时则无需常开。
- **CPU Steal 迁核前提：** 动态核避让依赖 `cpuset` 内存在未分配的干净空闲核；若所有允许的核心均已被分片占满，Rudis 仅告警而不会抢占其他分片的核心。
- **慢磁盘持久性权衡：** 自动开启 `no-appendfsync-on-rewrite yes` 会略微放宽慢盘 AOF 重写期间的宕机持久性窗口，以换取前台 p99 延迟可控。

```bash
cargo build --release
# 验证三大灰故障自愈保护（单元测试 + 真实复制 E2E）
cargo test --lib test_slow_replica_alert_and_master_protection
cargo test --lib test_noisy_neighbor_steal_alert_and_core_avoidance
cargo test --lib test_slow_disk_io_alert_and_auto_degradation
cargo test --test e2e_replication test_slow_replica_protect_master_keeps_healthy_replica_e2e -- --exact
```

---

*上一篇：[第 9 篇：Pub/Sub、Streams 与原生 Kafka 网关](09-pubsub-streams-and-kafka-gateway.md) | 下一篇：[第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验](11-cloud-native-s3-k8s-operator-and-dx.md) | [系列目录](README.md)*
