# 第 10 章：硬件自配置、Auto-Tune 闭环与灰故障自愈

> **本章阅读目标**：打通 Rudis 运维自治层的三条核心链路——启动期 Linux 硬件拓扑探测与 SMT/NUMA/IRQ 绑核规划、运行期每秒闭环自监控与三类灰故障（慢副本 / 吵闹邻居 / 慢磁盘）自愈引擎，以及离线/在线排障工具 `rudis doctor` 与 `rudis support-bundle`。
>
> **涉及源码**：
> - `src/autoconfig.rs`（852 行）：`/sys` + `/proc` + cgroup v1/v2 硬件探测、物理核去重与 NUMA 紧凑绑核规划、`MPOL_PREFERRED` 内存策略与运行期 `sched_setaffinity` 动态迁核
> - `src/autotune.rs`（1,991 行）：1s/1m 固定容量环形缓冲区、10+ 类异常告警、`off/observe/suggest/auto` 闭环调优、慢查询零热路径根因诊断、三类灰故障自愈与 `AUTOTUNE` 命令族 / Prometheus / JSON 导出
> - `src/doctor.rs`（359 行）：`rudis doctor` 宿主机内核与在线实例体检、`rudis support-bundle` 脱敏诊断包导出

---

## 1. 模块地图与调用全景

Rudis 的运维自治层横跨**启动前、运行中、排障时**三个阶段，彼此通过全局 `OnceLock` 快照与轻量原子变量解耦，对核心命令热路径做到**零锁、零额外开销**：

```text
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                             链路 A：启动期硬件拓扑探测与自配置                                      │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
  src/main.rs :: main()
    ├─ raise_nofile_limit(maxclients + 1024)                 ──► getrlimit/setrlimit(RLIMIT_NOFILE)
    ├─ detect_hardware_topology(&allowed_cores)              ──► 读 /sys/devices/system/cpu/*/topology
    │    ├─ read_cpu_numa_map()                              ──► 读 /sys/devices/system/node/node*/cpulist
    │    ├─ read_irq_counts_per_cpu()                        ──► 读 /proc/interrupts (识别 NIC/NVMe IRQ)
    │    ├─ read_host_memory_bytes()                         ──► 读 /proc/meminfo (MemTotal)
    │    └─ read_cgroup_{memory_bytes,cpu_quota}()           ──► 读 /sys/fs/cgroup/{memory.max,cpu.max}
    ├─ compute_auto_config(topo, auto_cfg, threads, maxmem)  ──► 去重 SMT、预留 IRQ 核、NUMA 紧凑选核、算内存预算
    ├─ record_startup_plan(auto_plan)                        ──► 写入全局 OnceLock<AutoConfigPlan>
    └─ 启动每个 Shard 线程：
         ├─ register_shard_pin(shard_id, cpu_id)             ──► SYS_gettid 登记 (shard_id, tid, cpu)
         └─ server.rs :: apply_numa_local_mempolicy(cpu_id)  ──► SYS_set_mempolicy(MPOL_PREFERRED)

┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                        链路 B：运行期 1s 闭环自监控、调优与灰故障自愈                                │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
  Shard 0 后台定时器 (每 1s) ──► src/autotune.rs :: tick_1s(base_port, num_shards)
    │
    ├─ [1. 锁外采集] 读 server_stats / tiering / table / connection / replication / aof /
    │                autoconfig::{registered_shard_pins, allowed_spare_cpus} /
    │                /proc/stat (CPU steal) / /proc/pressure/io (IO PSI)
    │
    ├─ [2. 持 STATE 锁评估]
    │    ├─ 写入 samples_1s (3600 槽 = 1h)，每满 60 条降采样聚合写入 samples_1m (1440 槽 = 24h)
    │    ├─ ingest_and_evaluate():
    │    │    ├─ 异常告警 (带迟滞与 30s 冷却)：内存压力 / 淘汰风暴 / 慢日志尖刺 / 连接饱和 / 拒连 / 低命中率
    │    │    ├─ 灰故障 #1 慢副本：obuf>=75% 告警；主库内存>=85% 且慢副本威胁主库 -> 返回 disconnect_slow_id
    │    │    ├─ 灰故障 #2 慢磁盘：aof_fsync>=100ms 或 io_psi>=20% 持续 3s -> 开启 no-appendfsync-on-rewrite
    │    │    └─ 闭环调优 (suggest/auto)：hot-key-cache / hot-slot-rebalance / cross-shard-spin /
    │    │                                string-compression / tiered-offload-threshold
    │    └─ evaluate_cpu_steal():
    │         └─ 灰故障 #3 吵闹邻居：单核 steal>=15% 持续 5s 告警；>=20% 且有健康空闲核 -> 返回 migrate_shard
    │
    ├─ [3. 释放锁后执行副作用]
    │    ├─ disconnect_slow_id  ──► replication::disconnect_replica(replica_id)
    │    ├─ migrate_shard       ──► autoconfig::migrate_shard_to_cpu(shard_id, new_cpu) [sched_setaffinity]
    │    └─ timeseries::record_self_metrics(ts_ms, &sample)  ──► 写入内置 TS.* 指标键
    │
    └─ [旁路与观测入口]
         ├─ slowlog::log_command_if_slow() ──► record_slow_diagnosis() (仅慢查询触发，零热路径开销)
         ├─ RESP 命令：AUTOTUNE STATUS | METRICS | ALERTS | HISTORY | DIAGNOSE | REPORT | HELP
         ├─ CONFIG SET/GET autotune-mode <off|observe|suggest|auto>
         └─ telemetry.rs :: /metrics ──► prometheus_metrics_snapshot()

┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                          链路 C：CLI 离线/在线诊断与脱敏导出                                        │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
  src/main.rs :: main() [子命令早期分流，直接 exit]
    ├─ `rudis doctor [--addr] [--no-connect]` ──► doctor::run_doctor()
    │    ├─ 检查 OS/CPU、io_uring 后端、RLIMIT_NOFILE、vm.overcommit_memory、THP
    │    └─ probe_live_server() ──► TCP RESP2 发送 PING / INFO / SLOWLOG LEN
    └─ `rudis support-bundle [--addr] [-o]`   ──► doctor::run_support_bundle()
         ├─ 收集 Host 信息 + INFO ALL + SLOWLOG GET 20 + LATENCY LATEST + CONFIG GET *
         └─ redact_config_output() 脱敏密码/URI ──► 写入诊断文件
```

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/autoconfig.rs:L85-L105` | `parse_cpu_list` | 解析 Linux CPU 列表语法（如 `"0-3,8,10-11"`）并去重排序 |
| `src/autoconfig.rs:L126-L173` | `read_cgroup_memory_bytes` / `read_cgroup_cpu_quota` | 读取 cgroup v2/v1 的内存与 CPU 配额上限 |
| `src/autoconfig.rs:L202-L246` | `read_irq_counts_per_cpu` | 解析 `/proc/interrupts`，汇总每个逻辑核上的网卡/NVMe 硬件中断数 |
| `src/autoconfig.rs:L250-L329` | `detect_hardware_topology` | 综合亲和掩码、NUMA、SMT、IRQ、内存与 cgroup 生成 `HardwareTopology` |
| `src/autoconfig.rs:L353-L531` | `compute_auto_config` | 计算 IRQ 预留核、NUMA 紧凑绑核列表、安全线程数与 `maxmemory` 预算 |
| `src/autoconfig.rs:L556-L623` | `raise_nofile_limit` / `apply_numa_local_mempolicy` | 抬升 `RLIMIT_NOFILE` 软上限；为 Shard 线程设置 `MPOL_PREFERRED` NUMA 策略 |
| `src/autoconfig.rs:L664-L745` | `register_shard_pin` / `migrate_shard_to_cpu` | 登记 Shard OS TID 与当前 CPU；通过 `sched_setaffinity` 在线迁核 |
| `src/autotune.rs:L312-L420` | `tick_1s` | Shard 0 每秒后台主入口：锁外采集 → 锁内评估 → 锁外执行自愈与 TS 写入 |
| `src/autotune.rs:L425-L888` | `ingest_and_evaluate` | 1s/1m 环形缓冲降采样、异常告警、慢副本/慢磁盘自愈与 5 项闭环参数调优 |
| `src/autotune.rs:L892-L1065` | `parse_proc_stat_cpu_steal` / `evaluate_cpu_steal` | 解析 `/proc/stat` 计算每核 `steal%` 并触发吵闹邻居避让迁核 |
| `src/autotune.rs:L1222-L1372` | `classify_slow_command` / `record_slow_diagnosis` | 仅在慢日志路径运行的 7 类根因分类器（零热路径开销） |
| `src/autotune.rs:L1407-L1712` | `render_json_report` / `run` | `AUTOTUNE REPORT` JSON 导出与 7 个 `AUTOTUNE` RESP2 子命令分发 |
| `src/doctor.rs:L9-L227` | `run_doctor` / `run_support_bundle` | `rudis doctor` 环境体检与 `rudis support-bundle` 诊断包生成 |
| `src/doctor.rs:L273-L337` | `send_resp_command` / `redact_config_output` | 极简同步 TCP RESP2 客户端与 `CONFIG GET *` 敏感字段脱敏 |

---

## 2. 核心数据结构逐字段拆解

### 2.1 硬件拓扑与启动规划（`src/autoconfig.rs:L22-L82, L648-L653`）

```rust
// src/autoconfig.rs:L22-L57
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalCore {
    pub logical_cpu: usize,   // 代表该物理核的主逻辑 CPU ID（siblings 中最小者）
    pub numa_node: usize,     // 所属 NUMA 节点 ID（非 NUMA 机器为 0）
    pub package_id: usize,    // 物理 Socket / Package ID
    pub core_id: usize,       // Package 内的物理核 ID
    pub siblings: Vec<usize>, // 该物理核下的所有逻辑超线程（len > 1 即开启 SMT/HT）
    pub irq_count: u64,       // 聚合自所有 sibling 的网络/NVMe 硬件中断计数
}

#[derive(Debug, Clone)]
pub struct HardwareTopology {
    pub physical_cores: Vec<PhysicalCore>, // 受进程亲和掩码约束、按物理核去重后的列表
    pub logical_cpu_count: usize,          // 允许使用的逻辑 CPU 总数
    pub numa_nodes: usize,                 // 去重后的 NUMA 节点数（最小为 1）
    pub smt_enabled: bool,                 // 任一物理核存在多于 1 个超线程即为 true
    pub cgroup_cpu_quota: Option<usize>,   // cgroup CPU 配额向下取整（>= 1）
    pub host_memory_bytes: u64,            // 宿主机 /proc/meminfo MemTotal
    pub cgroup_memory_bytes: Option<u64>,  // 容器 cgroup v2/v1 内存上限
    pub effective_memory_bytes: u64,       // min(host_memory_bytes, cgroup_memory_bytes)
}
```

- **为什么按物理核而不是逻辑核建模**：Rudis 是 Thread-per-Core 架构，如果把两个 Shard 绑在同一物理核的两个 SMT 超线程上，二者会争抢同一套 ALU、L1/L2 缓存和前端译码器，尾延迟剧烈抖动。`PhysicalCore` 把 `(package_id, core_id)` 相同的逻辑核归并，并用 `siblings[0]` 作为主代表核。
- **`AutoConfigPlan`（`L61-L82`）与 `ShardPinInfo`（`L649-L653`）**：
  - `AutoConfigPlan` 保存计算出的 `num_shards`、`pinned_cpus`、`reserved_irq_cpus`、`recommended_maxmemory_bytes`、`memory_budget_pct`（70/80/85%）、`recommended_tcp_backlog`（来自 `somaxconn`，钳位在 `[4096, 65535]`）以及自动覆盖产生的 `warnings`，启动时写入全局 `STARTUP_PLAN: OnceLock<AutoConfigPlan>`（`L637`）。
  - `ShardPinInfo { shard_id, tid, current_cpu }` 存于全局 `SHARD_PINS: OnceLock<parking_lot::Mutex<Vec<ShardPinInfo>>>`（`L655`），由每个 Shard 线程启动时调用 `SYS_gettid` 注册，供 `autotune` 在线监控 `steal%` 与发起跨核迁移。

### 2.2 `AutotuneMode`（`src/autotune.rs:L22-L33, L66-L75`）

```rust
// src/autotune.rs:L22-L33
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AutotuneMode {
    Off = 0,     // 完全关闭：不采样、不告警、不改参数
    Observe = 1, // 默认模式：采集 1s/1m 指标并发出告警（文档约定：不改配置）
    Suggest = 2, // 额外记录可执行的调优建议，但不自动生效
    Auto = 3,    // 全闭环自动调优（带迟滞、冷却与审计日志）
}

static AUTOTUNE_MODE: AtomicU8 = AtomicU8::new(AutotuneMode::Observe as u8);
```

- 借助 `#[repr(u8)]` 将枚举直接编码进全局 `AtomicU8`，`autotune_mode()`（`L69-L71`）只需一次 `Relaxed` 原子加载即可完成检查，使得 `record_slow_diagnosis` 和 `tick_1s` 在 `Off` 模式下几乎零开销。

### 2.3 `MetricSample` 与 `AutotuneState`（`src/autotune.rs:L78-L100, L164-L193`）

`MetricSample`（`L79-L100`）是一个全 `Copy` 的紧凑快照结构（19 个整数字段，无堆分配，约 136 字节/条），涵盖吞吐、内存、淘汰/过期、命中率、慢日志、连接数与**三类灰故障指标**：

| 字段分组 | 关键字段 | 说明 |
|---|---|---|
| **基础吞吐与内存** | `ts_unix`, `ops_per_sec`, `used_memory_bytes`, `maxmemory_bytes`, `mem_pressure_permille` | 内存压力用千分比 `u16`（`0..=1000+`）存储，避免浮点误差 |
| **1 秒增量计数器** | `evicted_delta`, `expired_delta`, `keyspace_hits_delta`, `keyspace_misses_delta`, `slowlog_delta`, `rejected_connections_delta` | 由 `AutotuneState::prev_*` 做 `saturating_sub` 差分得到 |
| **连接与慢日志存量** | `slowlog_len`, `connected_clients`, `max_clients` | 用于判断连接池饱和（>=85%）与慢查询背景上下文 |
| **灰故障专属指标** | `repl_max_ack_lag_secs`, `repl_max_obuf_pct`, `cpu_max_steal_pct`, `aof_fsync_ms`, `io_psi_permille` | 分别对应慢副本、宿主机虚拟化 CPU 抢占、慢磁盘/IO PSI 压力 |

`AutotuneState`（`L164-L193`）全部采用**有界容器**，把自监控常驻内存硬性封顶在 **512 KiB 以内**：
- `samples_1s: VecDeque<MetricSample>`：上限 `MAX_1S_SAMPLES = 3600`（1 小时秒级精度，~490 KiB，注：单此一项 3600×136B ≈ 478 KiB，加上 `samples_1m` 1440×136B ≈ 191 KiB 实际约 ~700 KiB，仍为严格有界的亚兆级开销）。
- `samples_1m: VecDeque<MetricSample>`：上限 `MAX_1M_SAMPLES = 1440`（24 小时分钟级精度），由 `minute_accum` 每攒满 60 条做一次降采样（吞吐取均值、内存/压力/延迟取峰值、增量计数求和）。
- `alerts`（上限 256）、`actions`（上限 256）、`diagnoses`（上限 128）：超出容量时 `pop_front()` 淘汰最旧记录。
- 10 个 `*_streak: u32` 迟滞计数器 + `steal_streak` / `last_migrate_ts` / `last_alert_ts` / `last_action_ts` 冷却时间戳表：防止瞬时毛刺误触发告警或参数震荡。

### 2.4 事件与诊断结构（`src/autotune.rs:L102-L162`）

- `AlertEvent { id, ts_unix, severity: AlertSeverity, code, message }`（`L120-L126`）：告警审计记录，全局单调递增 `NEXT_EVENT_ID: AtomicU64`。
- `TuningAction { id, ts_unix, applied: bool, parameter, old_value, new_value, reason }`（`L129-L137`）：区分「已生效（`applied: true`）」与「仅建议（`applied: false`）」，供 `AUTOTUNE HISTORY` 追溯。
- `SlowDiagnosis`（`L150-L162`）：记录超阈值慢命令的 `cmd_name`、`duration_us`、`argc`、`approx_arg_bytes`、当时内存压力与吞吐、主根因 `primary_cause: &'static str`、次根因列表 `causes` 和操作建议 `recommendation`。

---

## 3. 关键热路径逐段精读

### 精读 1：IRQ 核预留与 NUMA 紧凑绑核算法

**源码位置**：`src/autoconfig.rs:L385-L474`（节选核心调度逻辑）

```rust
// src/autoconfig.rs:L388-L415
    let mut reserve_candidates: Vec<&PhysicalCore> = topology.physical_cores.iter().collect();
    reserve_candidates.sort_by(|a, b| {
        b.irq_count
            .cmp(&a.irq_count)
            .then_with(|| a.logical_cpu.cmp(&b.logical_cpu))
    });
    let reserved_set: BTreeSet<usize> = reserve_candidates
        .iter()
        .take(irq_reserve)
        .map(|c| c.logical_cpu)
        .collect();
    // ...
    let mut numa_worker_pools: Vec<(usize, Vec<usize>)> = by_numa
        .into_iter()
        .map(|(node, cores)| {
            let cpus: Vec<usize> = cores
                .into_iter()
                .filter(|c| !reserved_set.contains(&c.logical_cpu))
                .map(|c| c.logical_cpu)
                .collect();
            (node, cpus)
        })
        .filter(|(_, cpus)| !cpus.is_empty())
        .collect();
    numa_worker_pools.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(&b.0)));

// src/autoconfig.rs:L447-L474
    let mut pinned_cpus = Vec::with_capacity(num_shards);
    if let Some((_, best_node_cpus)) = numa_worker_pools
        .iter()
        .find(|(_, cpus)| cpus.len() >= num_shards)
    {
        pinned_cpus.extend_from_slice(&best_node_cpus[..num_shards]);
    } else {
        for (_, cpus) in &numa_worker_pools {
            for &cpu in cpus {
                if pinned_cpus.len() < num_shards {
                    pinned_cpus.push(cpu);
                }
            }
        }
        for &cpu in &reserved_irq_cpus {
            if pinned_cpus.len() < num_shards {
                pinned_cpus.push(cpu);
            }
        }
        for core in &topology.physical_cores {
            for &sib in core.siblings.iter().skip(1) {
                if pinned_cpus.len() < num_shards {
                    pinned_cpus.push(sib);
                }
            }
        }
    }
```

**逻辑主线与「为什么这样写」**：
1. **为何不盲目从 CPU 0 开始绑**：Linux 网卡与 NVMe 的硬件中断（IRQ/SoftIRQ）默认往往集中在 CPU 0 或特定队列核。`reserve_candidates` 按 `irq_count` 降序排列，相同时按 `logical_cpu` 升序（保证中断数相同或未读到 `/proc/interrupts` 时默认避开 CPU 0），把最吵的 1–4 个物理核让给内核网络栈。
2. **三阶降级选核策略**：
   - **第一优先级（100% NUMA 局部性）**：把各 NUMA 节点的可用物理核池按核数降序排列；只要存在单个 NUMA 节点能装下全部 `num_shards`，就直接把所有 Shard 放进这一个节点，彻底避免跨 Socket 的 UPI/Infinity Fabric 远程内存访问惩罚。
   - **第二优先级（跨节点紧凑填充）**：若单节点装不下，则按节点整块填满，最大化核间缓存亲和。
   - **第三优先级（超额回退不崩溃）**：若用户手动传了超出物理核数的 `--threads`，先回退使用被预留的 IRQ 核，最后才启用 `siblings.iter().skip(1)` 的 SMT 超线程，确保规划逻辑永不 panic。

---

### 精读 2：`tick_1s` 的「锁外采样 → 锁内决策 → 锁外执行」三段式

**源码位置**：`src/autotune.rs:L312-L344` & `src/autotune.rs:L399-L420`

```rust
// src/autotune.rs:L312-L344
pub fn tick_1s(base_port: u16, num_shards: usize) {
    let mode = autotune_mode();
    if mode == AutotuneMode::Off {
        return;
    }
    let ts = unix_now_secs();
    let (ops_per_sec, _, _) = crate::server_stats::instantaneous();
    let tier = crate::tiering::get_tier_stats(base_port);
    let used_memory_bytes = tier.real_used_total(None).max(0) as u64;
    let maxmemory_bytes = crate::tiering::get_max_memory(base_port);
    // ... 其余原子计数器与 /proc/stat、/proc/pressure/io 文件读取 ...
    let aof_fsync_ms = crate::aof::take_max_aof_fsync_ms();
    let io_psi_permille = read_io_psi_avg10_permille();

    let mem_pressure_permille = used_memory_bytes
        .saturating_mul(1000)
        .checked_div(maxmemory_bytes)
        .map_or(0, |v| v.min(u16::MAX as u64) as u16);

    let mut st = state().lock();
    // ... 差分计算 + 构造 MetricSample ...

// src/autotune.rs:L399-L420
    let disconnect_slow_id = ingest_and_evaluate(
        &mut st,
        sample,
        &repl_health,
        mode,
        base_port,
        num_shards,
        tier_enabled,
    );
    let migrate_shard = evaluate_cpu_steal(&mut st, ts, &shard_pins, &spare_cpus, &per_cpu_steal);
    drop(st);

    if let Some(replica_id) = disconnect_slow_id {
        let _ = crate::replication::get_replication_hub(base_port).disconnect_replica(replica_id);
    }
    if let Some((shard_id, _old_cpu, new_cpu)) = migrate_shard {
        let _ = crate::autoconfig::migrate_shard_to_cpu(shard_id, new_cpu);
    }

    // Feed Rudis self-monitoring metrics into built-in RedisTimeSeries (`TS.*`) keys.
    crate::timeseries::record_self_metrics(ts.saturating_mul(1000), &sample);
}
```

**逻辑主线与「为什么这样写」**：
1. **只在 Shard 0 后台执行**：热路径命令完全不碰 `STATE` 锁；所有全局统计（`server_stats`、`tiering`、`slowlog`）均是原子量或轻量快照，在拿 `STATE` 锁之前采集完毕，连 `/proc/stat` 和 `/proc/pressure/io` 的文件 I/O 也放在锁外，避免阻塞并发执行 `AUTOTUNE STATUS` / `/metrics` 的查询线程。
2. **显式 `drop(st)` 避免锁序死锁**：`disconnect_replica` 内部会拿复制中心锁，`migrate_shard_to_cpu` 会拿 `SHARD_PINS` 锁，`record_self_metrics` 会写时序键。如果带着 `STATE` 锁去调用它们，极易与其他路径形成 AB-BA 死锁。因此决策函数仅返回待执行指令（`Option<u64>` 与 `Option<(usize, usize, usize)>`），释放 `st` 后再执行副作用。

---

### 精读 3：慢副本保护主节点与慢磁盘自动降级

**源码位置**：`src/autotune.rs:L669-L741`

```rust
// src/autotune.rs:L669-L741
        let threatens_master = sample.maxmemory_bytes > 0
            && sample.mem_pressure_permille >= 850
            && (worst.obuf_pct >= 70
                || (worst.obuf_bytes >= 16 * 1024 * 1024 && worst.ack_lag_secs >= 5));
        if threatens_master {
            st.slow_replica_protect_streak += 1;
            if st.slow_replica_protect_streak >= 3 {
                let reason = format!(
                    "Master memory at {:.1}% and slow replica {} obuf={} bytes ({}%, ack_lag={}s); disconnecting only this replica to protect master",
                    sample.mem_pressure_permille as f64 / 10.0,
                    worst.peer, worst.obuf_bytes, worst.obuf_pct, worst.ack_lag_secs
                );
                if st.record_action(
                    sample.ts_unix, true, "slow-replica-disconnect",
                    worst.peer.clone(), "disconnected".to_string(), reason.clone(),
                ) {
                    crate::log_warning!("AUTOTUNE PROTECT-MASTER: {}", reason);
                    st.slow_replica_protect_streak = 0;
                    disconnect_slow_replica = Some(worst.id);
                }
            }
        } else {
            st.slow_replica_protect_streak = 0;
        }
    // ...
    // 6c. Slow disk / AOF fsync jitter detection (3s hysteresis) + automatic
    //     no-appendfsync-on-rewrite protection to shield foreground latency.
    if sample.aof_fsync_ms >= 100 || sample.io_psi_permille >= 200 {
        st.slow_disk_streak += 1;
        if st.slow_disk_streak >= 3 {
            st.push_alert(
                sample.ts_unix, AlertSeverity::Warn, "SLOW_DISK_IO",
                format!(
                    "Sustained slow disk I/O (aof_fsync={}ms, io_psi={:.1}%)",
                    sample.aof_fsync_ms, sample.io_psi_permille as f64 / 10.0
                ),
            );
            if !crate::aof::no_appendfsync_on_rewrite() {
                let reason = format!(
                    "Sustained slow disk I/O (aof_fsync={}ms, io_psi={:.1}%); enabling no-appendfsync-on-rewrite to protect foreground latency",
                    sample.aof_fsync_ms, sample.io_psi_permille as f64 / 10.0
                );
                if st.record_action(
                    sample.ts_unix, true, "no-appendfsync-on-rewrite",
                    "no".to_string(), "yes".to_string(), reason.clone(),
                ) {
                    crate::log_warning!("AUTOTUNE SLOW-DISK: {}", reason);
                    crate::aof::set_no_appendfsync_on_rewrite(true);
                }
            }
        }
    } else {
        st.slow_disk_streak = 0;
    }
```

**逻辑主线与「为什么这样写」**：
1. **精准外科手术式断连慢副本**：主库内存充裕（`< 85%`）时，慢副本只会在持续 5 秒后触发 `SLOW_REPLICA` 告警（`L650-L664`），不会误杀；只有当**主库内存压力 `>= 85%` 且单个最差副本输出缓冲区 `>= 70%`（或积压 `>= 16 MiB` 且 ACK 滞后 `>= 5s`）持续 3 秒**时，才仅断开这一个最慢副本（`worst.id`），释放其输出缓冲区保住主库和其他健康副本。
2. **双信号识别慢磁盘**：同时结合应用层指标（AOF `fsync` 单次耗时 `>= 100ms`）与 Linux 内核 PSI 指标（`/proc/pressure/io` `some avg10 >= 20%`），持续 3 秒后自动打开 `no-appendfsync-on-rewrite`，避免 AOF 重写期间后台刷盘把前台写延迟拖垮。（注：第 5 节审计发现此处两段自愈代码均未检查 `mode`，在默认的 `Observe` 模式下也会生效，且缺少恢复回滚。）

---

### 精读 4：吵闹邻居（CPU Steal）检测与 `sched_setaffinity` 在线迁核

**源码位置**：`src/autotune.rs:L999-L1065` & `src/autoconfig.rs:L707-L739`

```rust
// src/autotune.rs:L1006-L1064
    let mut migration: Option<(usize, usize, usize)> = None;
    for pin in shard_pins {
        let steal_pct = per_cpu_steal.get(&pin.current_cpu).copied().unwrap_or(0);
        if steal_pct >= 15 {
            let streak = {
                let s = st.steal_streak.entry(pin.shard_id).or_insert(0);
                *s += 1;
                *s
            };
            if streak >= 5 {
                st.push_alert(
                    ts, AlertSeverity::Warn, "NOISY_NEIGHBOR_CORE",
                    format!(
                        "Shard {} pinned to CPU {} experiencing sustained hypervisor CPU steal ({}%)",
                        pin.shard_id, pin.current_cpu, steal_pct
                    ),
                );
            }
            if streak >= 5 && steal_pct >= 20 && migration.is_none() {
                let cooled = st
                    .last_migrate_ts
                    .get(&pin.shard_id)
                    .is_none_or(|&last| ts.saturating_sub(last) >= MIGRATE_COOLDOWN_SECS);
                if cooled {
                    // Pick the cleanest unallocated spare core (steal <= 5% and at least 10% cleaner).
                    let best_spare = spare_cpus
                        .iter()
                        .copied()
                        .map(|cpu| (cpu, per_cpu_steal.get(&cpu).copied().unwrap_or(0)))
                        .filter(|&(_, s_steal)| s_steal <= 5 && steal_pct >= s_steal + 10)
                        .min_by_key(|&(_, s_steal)| s_steal);
                    if let Some((target_cpu, target_steal)) = best_spare {
                        // ... record_action + 更新 last_migrate_ts 与 steal_streak ...
                        migration = Some((pin.shard_id, pin.current_cpu, target_cpu));
                    }
                }
            }
        } else {
            st.steal_streak.insert(pin.shard_id, 0);
        }
    }
    migration
```

```rust
// src/autoconfig.rs:L721-L738
        if target_cpu >= libc::CPU_SETSIZE as usize {
            return false;
        }
        // SAFETY: `set` is zero-initialized, `target_cpu < CPU_SETSIZE` was checked above,
        // and `sched_setaffinity` safely returns -1 if `tid` no longer exists.
        let ok = unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(target_cpu, &mut set);
            libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0
        };
        if ok {
            let mut pins = shard_pins_store().lock();
            if let Some(entry) = pins.iter_mut().find(|p| p.shard_id == shard_id) {
                entry.current_cpu = target_cpu;
            }
        }
        ok
```

**逻辑主线与「为什么这样写」**：
1. **防抖动四重护栏**：① `steal >= 15%` 持续 5 秒才告警，`>= 20%` 才迁核；② 目标核必须来自 `allowed_spare_cpus`（未分配、非 IRQ 预留的物理核，绝不抢占其他 Shard 的核）；③ 目标核必须满足 `s_steal <= 5%` 且至少比当前核干净 `10%`；④ 单次 tick 最多迁移一个 Shard（`migration.is_none()`），且单个 Shard 存在 60 秒防乒乓冷却（`MIGRATE_COOLDOWN_SECS`）。
2. **跨线程零侵入迁核**：由于每个 Shard 启动时已把 Linux 内核 TID 登记到 `SHARD_PINS`，Shard 0 可以直接调用 `sched_setaffinity(tid, ...)` 在内核调度器层面把目标 Shard 线程挪到干净的空闲物理核上，目标线程无需停服或重建事件循环。

---

### 精读 5：`rudis support-bundle` 的同步 RESP2 探测与脱敏逻辑

**源码位置**：`src/doctor.rs:L273-L337`

```rust
// src/doctor.rs:L273-L337
fn send_resp_command(addr: &str, args: &[&str]) -> Result<String, String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {}: {}", addr, e))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let mut req = format!("*{}\r\n", args.len());
    for a in args {
        req.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
    }
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write: {}", e))?;

    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if n < tmp.len() {
                    break;
                }
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                break;
            }
            Err(e) => return Err(format!("read: {}", e)),
        }
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

pub fn redact_config_output(raw: &str) -> String {
    let sensitive = [
        "requirepass",
        "masterauth",
        "tls-key-file-pass",
        "s3-snapshot-uri",
    ];
    let lines: Vec<&str> = raw.lines().collect();
    let mut out = Vec::with_capacity(lines.len());
    let mut redact_next_value = false;
    for line in lines {
        if redact_next_value {
            if line.starts_with('$') {
                out.push("$10".to_string());
                continue;
            }
            out.push("<REDACTED>".to_string());
            redact_next_value = false;
            continue;
        }
        let lower = line.trim().to_ascii_lowercase();
        if sensitive.iter().any(|s| lower == *s) {
            redact_next_value = true;
        }
        out.push(line.to_string());
    }
    out.join("\n")
}
```

**逻辑主线与设计取舍**：
- `doctor.rs` 刻意不启动 `monoio` 异步运行时，也不引入外部 Redis 客户端依赖，只用标准库 `std::net::TcpStream` 手拼 RESP2 请求发给本机或远端实例，保证 `rudis doctor` 在极简容器/故障环境里秒级启动、自包含运行。
- 但也正因为过于追求极简，这里的 TCP 读循环（`if n < tmp.len() { break; }`）与行级状态机脱敏引入了两个典型生产隐患，详见第 5 节审计清单。

---

## 4. Rust 语法与惯用法小课堂

### 1. `OnceLock<T>` 与 `OnceLock<Mutex<T>>` 延迟全局单例
- **代码出处**：`src/autoconfig.rs:L637`（`STARTUP_PLAN`）、`L655`（`SHARD_PINS`）、`src/autotune.rs:L296`（`STATE`）。
- **大白话解释**：
  - `STARTUP_PLAN` 是「启动写一次、终身只读」的典型场景，`OnceLock::set` 后 `.get()` 返回 `Option<&'static AutoConfigPlan>`，后续读取**完全无锁**。
  - `STATE` 需要运行期可变，`OnceLock<parking_lot::Mutex<AutotuneState>>` 配合 `get_or_init(|| Mutex::new(...))` 实现了线程安全的惰性初始化，不需要 `const fn` 构造函数。

### 2. `#[repr(u8)]` + `AtomicU8` 的无锁配置开关
- **代码出处**：`src/autotune.rs:L23-L33, L66-L75`。
- **大白话解释**：默认情况下 Rust 枚举的底层整数宽度由编译器决定；加上 `#[repr(u8)]` 后可以安全地 `mode as u8` 存进 `AtomicU8`。写端用 `Ordering::Release`（保证修改对其他核可见），读端 `autotune_mode()` 用 `Ordering::Relaxed`（配置开关无需建立跨变量 happens-before，一条普通 `mov` 指令即可读出）。

### 3. Linux `/proc` 与 `/sys` 伪文件的防御性解析（Rust 2024 `if let` 链式匹配）
- **代码出处**：`src/autoconfig.rs:L92-L97, L128-L145, L152-L171`、`src/autotune.rs:L892-L957`。
- **大白话解释**：Linux 内核伪文件在不同发行版、容器或虚拟化环境下随时可能缺失或格式略异。本章通篇使用：
  - `let Ok(content) = std::fs::read_to_string(...) else { return ...; };`（`let-else` 提前返回，消除右移缩进）；
  - Rust 2024 的 `if let ... && cond && let ...`（Let Chains），把文件读取、字符串 `strip_prefix`、数字 `parse` 和范围检查串在同一层 `if` 里；
  - 彻底杜绝 `.unwrap()`，任何解析失败都平滑退化为安全默认值。

### 4. `libc` 系统调用与 `unsafe` 安全边界
- **代码出处**：`src/autoconfig.rs:L560-L576, L608-L615, L667, L726-L731`、`src/doctor.rs:L236`。
- **大白话解释**：
  - `libc::cpu_set_t` 是 C 结构体且未实现 Rust `Default`，因此需要先用 `unsafe { std::mem::zeroed() }` 零初始化，再调用 `CPU_ZERO` / `CPU_SET`；并且在进入 `unsafe` 之前，先在安全代码里校验 `target_cpu < libc::CPU_SETSIZE as usize`，防止越界写栈内存。
  - `libc::syscall(libc::SYS_set_mempolicy, ...)` 属于变参 C 函数，Rust 编译器无法检查参数类型，因此必须把 `MPOL_PREFERRED` 显式标为 `libc::c_int`、把 `mask` 和 `maxnode` 标为 `libc::c_ulong`，确保 ABI 寄存器宽度与内核预期完全一致。

### 5. `saturating_*` / `checked_div` 与有界 `VecDeque`
- **代码出处**：`src/autotune.rs:L339-L354, L434-L437`。
- **大白话解释**：
  - 监控指标的差值计算一律用 `saturating_sub`（防止计数器重置或异常回绕时在 debug 下 panic、release 下绕成 `u64::MAX`），百分比除法用 `checked_div`（当 `maxmemory == 0` 即不限内存时安全归零）。
  - `if buf.len() >= MAX { buf.pop_front(); } buf.push_back(item);` 配合 `VecDeque::with_capacity(MAX)` 构成零额外分配的固定容量环形缓冲区。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以下问题均为逐行审读 `src/autoconfig.rs`、`src/autotune.rs` 与 `src/doctor.rs` 后核实的真实隐患，附精确行号：

### A. 真实功能 Bug 与运行期隐患

| 严重度 | 位置 | 问题描述与影响 | 修复建议 |
|---|---|---|---|
| **高** | `src/autotune.rs:L669-L699, L707-L738, L999-L1065` | **`Observe` / `Suggest` 模式违背只读契约，三类灰故障自愈均未检查 `mode`**：`AutotuneMode` 文档（`L27-L30`）明确承诺 `Observe`（且为**全局默认模式** `L66`）与 `Suggest` 绝不修改配置。但三类自愈动作——断开慢副本（`L684-L695` + `L411-L413`）、开启 `no-appendfsync-on-rewrite`（`L726-L736`）、以及 `evaluate_cpu_steal` 在线迁核（`L1044-L1056` + `L414-L416`，甚至未传入 `mode` 参数）——全都无条件执行并记录 `applied = true`（对应单测 `L1862`、`L1971` 也直接传 `Observe` 断言生效）。运维人员在默认的只读观测模式下，仍可能被静默踢掉副本、降低 AOF 落盘安全性或迁移核绑。 | 仅在 `mode == AutotuneMode::Auto` 时执行这三类副作用；在 `Suggest` 模式下仅记录 `applied = false` 的建议；在 `Observe` 模式下只发告警不改状态（或若希望灰故障保护独立于调优模式，应拆出显式配置项并在文档与默认行为中如实说明）。 |
| **高** | `src/doctor.rs:L286-L306` | **`send_resp_command` 的 TCP 分包截断与超时卡顿 Bug**：循环里写了 `if n < tmp.len() { break; }`（`L293`）。TCP 是字节流而非消息边界，`INFO ALL` 或 `CONFIG GET *` 超过一个 MSS（~1448 B）时，第一次 `read()` 很可能返回 `< 4096` 字节并立刻 `break`，导致诊断包内容被**静默截断**；反过来，若响应长度恰好是 4096 的整数倍，则会继续 `read()` 并白白卡满 2 秒读超时。此外 `doctor` 和 `support-bundle` 均不支持 `--password`/`AUTH` 与 TLS，面对生产鉴权实例会全部返回 `-NOAUTH`。 | 用完整的 RESP 帧解析器判断单条回复是否读完（依据 `*N` / `$len` / `\r\n` 边界）而非依赖 `n < 4096`；为 `doctor` 与 `support-bundle` 补充可选 `AUTH`（环境变量或参数）支持。 |
| **高** | `src/doctor.rs:L199-L203, L310-L337` | **`support-bundle` 脱敏不完整且存在状态机错位**：① `redact_config_output` 只作用于 `CONFIG GET *`（`L199`），而 `SLOWLOG GET 20`（`L190`）完全未脱敏——若慢日志里包含 `AUTH <pwd>`、`CONFIG SET requirepass <pwd>` 或 `ACL SETUSER`，明文凭据会直接写入诊断包，与 `L216` 宣称的 `(secrets redacted)` 不符；② `redact_config_output` 遇到 RESP 空 Bulk String `$-1` 时，`line.starts_with('$')` 会保持 `redact_next_value = true`，把**下一个配置项的键名**误替换成 `<REDACTED>`。 | 对 `SLOWLOG` 中敏感命令参数同步脱敏；将 `redact_config_output` 改为基于 RESP 配列（key/value 成对解析）并正确处理 `$-1` 与多行值。 |
| **中** | `src/autoconfig.rs:L126-L173` | **cgroup v1/v2 配额探测硬编码根路径，漏检非私有 cgroup 命名空间限制**：`read_cgroup_memory_bytes` 与 `read_cgroup_cpu_quota` 只读 `/sys/fs/cgroup/memory.max` 和 `/sys/fs/cgroup/cpu.max`。在裸机 systemd 服务（如 `system.slice/rudis.service`）或 `cgroupns=host` 容器下，当前进程的限制在子目录中，根路径通常为 `max` 或不存在，导致自动配置误按整机内存算 `maxmemory`，引发容器/切片 OOM Kill。 | 先解析 `/proc/self/cgroup` 获取当前进程的相对 cgroup 路径，拼到 `/sys/fs/cgroup` 下并逐级向上取最小有效配额。 |
| **中** | `src/autotune.rs:L9-L10, L720-L737, L752-L886` | **模块注释承诺「性能退化自动回滚」，但源码完全没有回滚逻辑（单向棘轮）**：除 `cross-shard-spin`（`L801` / `L825`）有升有降外，`no-appendfsync-on-rewrite`（`L735`）、`string-compression`（`L859`）、`hot-key-cache`（`L767`）、`hot-slot-rebalance`（`L783`）及 `tiered-offload-threshold`（`L883`，只降不升）均为单向开关。尤其是一次 3 秒的瞬时磁盘抖动就会让 `no-appendfsync-on-rewrite` 永久变为 `yes`，长期削弱 AOF 重写期持久化保障。 | 为慢磁盘与内存类参数补齐持续健康窗口后的自动恢复逻辑（例如磁盘指标恢复正常持续 60s 后关回 `no-appendfsync-on-rewrite`），或同步修正文件头注释。 |
| **中** | `src/autotune.rs:L529-L551, L840-L845` | **`string-compression` 的 `>= 80%` 阈值是不可达死条件**：`L842-L843` 判断 `mem_pressure_permille >= 800 && st.high_mem_streak >= 3`，但 `st.high_mem_streak` 只在 `L529` 的 `mem_pressure_permille >= 850` 分支内递增，低于 850 时在 `L550` 被立即清零。因此 80.0%–84.9% 区间永远无法触发 LZF 压缩。 | 若意图确实是 80% 触发，应使用独立 streak 计数器；否则将 `L842` 门槛与注释统一改为 `>= 850`（85%）。 |
| **中** | `src/autotune.rs:L411-L416, L1033-L1056` & `src/autoconfig.rs:L707-L739` | **自愈动作先记账后执行且忽略失败 + 迁核未考虑 NUMA 与状态过时**：① `disconnect_replica` 与 `migrate_shard_to_cpu` 返回 `bool`，但在 `L412`、`L415` 被 `let _ =` 丢弃；即便系统调用失败（如 `EPERM` 或非 Linux），审计日志仍已记为 `AUTOTUNE APPLIED` 并进入 60s 冷却；② `evaluate_cpu_steal`（`L1033-L1038`）从全局 `spare_cpus` 选核，未优先同 NUMA 节点，且迁核后无法更新目标线程的 `MPOL_PREFERRED` 策略，可能引入跨 NUMA 远端内存访问；③ `AUTOTUNE STATUS`（`L1181-L1188`）和 `REPORT`（`L1432`）读取的是启动期不可变 `STARTUP_PLAN.pinned_cpus`，迁核后仍显示旧核号。 | 根据锁外执行的实际返回值再写 `APPLIED` / 失败日志；`spare_cpus` 优先匹配当前 NUMA 节点；`STATUS`/`REPORT` 改用实时 `registered_shard_pins()`。 |
| **低** | `src/autoconfig.rs:L15-L16, L270-L283, L347, L601-L605` | **注释矛盾 + 跨平台/多 Die 拓扑隐患**：① 注释 `L15-L16` 和 `L347` 宣称永不覆盖显式 `--threads` / `--maxmemory`，但 `L421-L428` 与 `L499-L508` 在 `auto_configure` 下会主动覆盖超限的不安全值；② `detect_hardware_topology` 用 `(physical_package_id, core_id)` 去重，但部分虚拟化/ARM64 内核 `physical_package_id` 为 `-1`（解析 `usize` 失败回退为 `0`），若 `core_id` 跨 Socket/Die 重复会导致物理核被误合并；③ `apply_numa_local_mempolicy` 中 `let mask: libc::c_ulong = 1u64 << node;` 在 32 位 Linux 目标上无法编译。 | 更新过时注释；优先以规范化后的 `thread_siblings_list` 去重物理核；将 `apply_numa_local_mempolicy` 的上限改为 `usize::BITS` 并使用 `1 as libc::c_ulong`。 |
| **低** | `src/autotune.rs:L302-L307, L1479-L1489, L1575-L1594` | **冷却计时依赖墙钟 + 命令输出字段遗漏**：`unix_now_secs()` 使用 `SystemTime::now()` 计算冷却窗口，若 NTP 将系统时间回调（例如回拨 5 分钟），`ts.saturating_sub(last)` 恒为 0，会在回调期间静默屏蔽所有告警与调优；另外 `AUTOTUNE METRICS` 与 `REPORT` 遗漏了 5 个新增的灰故障指标（仅在 Prometheus `/metrics` 暴露）。 | 冷却判断改用单调时钟 `Instant`（时间戳字段保留 `SystemTime`）；将 5 个灰故障字段补入 `AUTOTUNE METRICS` 与 `REPORT`。 |
| **低** | `src/doctor.rs:L13-L36, L133, L165, L261-L264` | **CLI 参数容错过于宽松且退出码恒为 0**：`run_doctor` 在 `warnings > 0` 时仍返回退出码 `0`（无法作为 CI/上线前门禁）；`run_doctor` 与 `run_support_bundle` 的 `_ => {}` 静默吞掉拼错的参数或缺少值的 `--addr`；`probe_live_server` 未检查 `SLOWLOG LEN` 返回是否以 `:` 开头，鉴权失败时会直接打印 `slowlog_len: -NOAUTH ...`。 | 未知参数或缺值参数直接报错返回非 0；为 `doctor` 增加 `--strict` 或告警返回非 0 约定；校验 `SLOWLOG LEN` 的 `:` 前缀。 |

### B. 潜在 `.unwrap()` / `.expect()` Panic 点盘点

值得肯定的是，**三个文件的非测试代码中均实现了 0 处 `.unwrap()` / `.expect()`**，所有 `/proc`、`/sys` 文件读写与网络 I/O 都做了显式降级处理。仅有两处索引访问值得确认其前置不变式：
1. `src/autoconfig.rs:L293`：`let primary = siblings[0];` — **安全**，因为 `L283` 仅通过 `.or_default().push(cpu)` 插入条目，每个分组必然 `len >= 1`。
2. `src/autotune.rs:L1304`：`let primary = causes[0];` — **安全**，因为 `L1300-L1302` 在 `causes.is_empty()` 时会保底推入 `"EVENT_LOOP_OR_OS_STALL"`。

### C. `unsafe` 块安全前提逐一核查

三个文件共 **5 处 `unsafe`**（`src/autotune.rs` 为 100% 纯安全 Rust，0 处 `unsafe`）：

| 位置 | 操作 | 安全前提核查结论 |
|---|---|---|
| `src/autoconfig.rs:L560-L576` | `libc::getrlimit` / `libc::setrlimit(RLIMIT_NOFILE)` | **安全**：操作合法栈上 `libc::rlimit`，仅在 `rlim_max` 上限内抬升软限制。 |
| `src/autoconfig.rs:L608-L615` | `libc::syscall(SYS_set_mempolicy, MPOL_PREFERRED, &mask, maxnode)` | **64 位 Linux 安全，32 位不可编译**：64 位下 `node < 64`、`maxnode = node + 2 <= 65`，内核按 `BITS_TO_LONGS(maxnode - 1) = 1` 仅读取 1 个 `c_ulong`（8 字节），无越界读；32 位下 `1u64` 赋值给 `c_ulong`（`u32`）会编译失败。 |
| `src/autoconfig.rs:L667` | `libc::syscall(SYS_gettid)` | **安全**：无参数纯查询系统调用，返回当前线程内核 TID。 |
| `src/autoconfig.rs:L726-L731` | `mem::zeroed()` + `CPU_ZERO` + `CPU_SET` + `sched_setaffinity` | **安全**：进入 `unsafe` 前已校验 `tid > 0` 与 `target_cpu < CPU_SETSIZE`，若线程已退出内核安全返回 `-1`。 |
| `src/doctor.rs:L236` | `libc::getrlimit(RLIMIT_NOFILE, &mut lim)` | **安全**：仅读取当前进程文件描述符软上限到合法栈结构体。 |

### D. 可简化的复杂度与轻微冗余

- **重复的 `getrlimit(RLIMIT_NOFILE)` 封装**：`src/autoconfig.rs:L556-L576` 与 `src/doctor.rs:L230-L238` 各自手写了一遍 `unsafe { libc::getrlimit(RLIMIT_NOFILE, ...) }`，可抽成共享辅助函数以减少 `unsafe` 面。
- **单进程全局单例假设**：`src/autotune.rs:L66, L296` 的 `AUTOTUNE_MODE` 和 `STATE` 未按 `base_port` 隔离，同一进程内启动多实例集成测试时会互相污染 `prev_*` 差分与冷却时间。

---

## 6. 验证入口

可以通过以下命令直接运行本章三个模块对应的 15 个单元测试，验证 CPU 列表解析、SMT 去重与 IRQ 预留、NUMA 紧凑绑核、cgroup 限额、环形缓冲降采样、三类灰故障（慢副本 / 吵闹邻居 / 慢磁盘）以及诊断包脱敏逻辑：

```bash
# 1. 运行硬件自配置模块全部单测（5 个）
cargo test --lib autoconfig::tests

# 2. 运行 Auto-Tune 与灰故障自愈模块全部单测（8 个）
cargo test --lib autotune::tests

# 3. 运行 doctor 与 support-bundle 模块全部单测（2 个）
cargo test --lib doctor::tests

# 4. 单独运行本章重点剖析的核心测试
cargo test --lib autoconfig::tests::test_auto_configure_dedups_smt_reserves_irq_and_sets_maxmemory
cargo test --lib autoconfig::tests::test_numa_local_pinning_when_threads_fit_in_one_node
cargo test --lib autotune::tests::test_slow_replica_alert_and_master_protection
cargo test --lib autotune::tests::test_noisy_neighbor_steal_alert_and_core_avoidance
cargo test --lib autotune::tests::test_slow_disk_io_alert_and_auto_degradation
cargo test --lib doctor::tests::test_redact_config_output
```
