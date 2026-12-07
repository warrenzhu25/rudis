> **语言：** [English](../13-chaos-engineering-gray-failures-and-upstream-bug-mining.md) | **中文**

# 第 13 篇：混沌工程、云上灰故障自愈，以及上游生产 Bug 挖掘实战

*我们如何把 Rudis 从「通过单元测试」推进到真正的生产就绪：8 场景实时集群混沌测试套件（36 秒全绿、0 丢 `WAIT 1` 写）、三大零配置云上灰故障自动保护，以及从 Valkey/Dragonfly 真实生产 commit 与 CI 中挖出的硬核 Bug 复盘。*

---

## 1. 通往生产就绪的两条互补路径

通过单元测试和 89 套官方 Redis/Valkey TCL 套件，只能证明**功能兼容**，并不能证明数据库能在凌晨三点的云上宿主机抖动中活下来。我们同步推进两条互补路径，并用 GitHub Issues（`#9`–`#15`）全程追踪根因与修复：

1. **主动混沌故障注入（`scripts/chaos_cluster.py`）**：针对真实运行中的 3M+3R 集群注入硬故障（`SIGKILL`、`SIGSTOP` 脑裂、槽迁移中途杀进程）和灰故障（慢 Replica 缓冲区积压、高 RTT WAN 网络抖动），对每一笔 `WAIT 1` 确认写做零丢数校验。
2. **上游生产 Bug 挖掘**：系统审计 `valkey-stable` 与 `dragonfly-repo` 近期真实生产修复与 CVE commit，把别人在生产中踩过的血坑提前堵死在 Rudis 之外。

---

## 2. 8 场景集群混沌工程套件（`scripts/chaos_cluster.py`）

所有场景均直接运行 release 二进制（`target/release/rudis`），维护严格的 `SET` + `WAIT 1` 确认账本，并在每次故障恢复后校验三条铁律：
- **16,384 个槽位** 100% 覆盖、无空洞无重叠（`cluster_state:ok`）；
- **100% 已确认写**精确可读（0 丢失、0 损坏）；
- 所有节点日志 **0 panic / `FATAL` / `SIGSEGV`**。

| 编号 | 场景 | 注入故障 | Release 实测结果 |
|---|---|---|---|
| **1** | Master `SIGKILL` 选主 | 写入中对 Master 0 执行 `kill -9` | Replica 3 在 **3.65–3.95s** 自动升主；450 条确认写 0 丢失 |
| **2** | 脑裂冻结与解冻 | `SIGSTOP` 冻结 Master 1（8s）→ Replica 4 升主 → `SIGCONT` 解冻 | 老 Master 1 自动降级为 `slave`；600 条确认写 0 丢失 |
| **3** | 在线 ASM 槽迁移 | 并发写入下执行 `CLUSTER MIGRATION IMPORT 10923 12922` | 2,000 个槽 **0.38–0.42s** 迁完；750 条确认写 0 丢失 |
| **3b** | ASM 迁移中途 `SIGKILL` | 填充 4,000 个在途 Key，迁移中途 `SIGKILL` 导入目标节点 | Replica 5 接管，16,384 槽完整，0 丢写 |
| **4** | Maxmemory 淘汰风暴 | 16 MiB `allkeys-lru` 节点灌入 6,000 × 4 KiB 大值 | 内存严格受控（`evicted=2,508`），`AUTOTUNE ALERTS` 正常触发，0 panic |
| **5** | 非对称断连增量恢复 | `SIGSTOP` replica + `CLIENT KILL TYPE replica` + 写 100 条缺口数据 → `SIGCONT` | **0.25–0.41s** 完成 **`PSYNC2 +CONTINUE`** 增量追平（`sync_partial_ok 0→1`，`sync_full` 不变） |
| **6** | 慢 Replica 灰故障保主 | 1 健康 replica + 1 卡死 TCP replica + Master 内存 ≥85% | `AUTOTUNE` 保主规则 **0.20–0.40s** 精准只断慢 replica；健康节点零受影响 |
| **7** | 高 RTT 网络抖动代理 | 零 root 纯 Python `LatencyProxy`（80ms ± 40ms RTT）+ 中途断链 | **0.41s** 经 `PSYNC2 +CONTINUE` 收敛；80/80 key 完好，0 panic |

全套 8 个场景仅需 **36 秒**、零 root 权限，已接入 `.github/workflows/extended.yml` 夜间 CI（`cluster_chaos`）。

---

## 3. 零配置云上灰故障自愈设计

云上生产最难防的不是进程直接崩溃，而是**灰故障（Gray Failure）**：进程活着、心跳没断，但单个慢 replica 拖垮 Master 内存，或者宿主机物理核邻居抢占（Noisy Neighbor）让单 shard 尾延迟飙升。

我们在设计时坚持四条极简工程原则：**防误伤、保主优先、零人工配置负担、越简单越可靠**——全部挂载在 shard 0 每秒一次的后台 tick（**零热路径开销**），不增加任何需要运维背诵的新开关：

### 3.1 慢 Replica 反压监测与自动保主（`f70f3f9`，Issue #12）
- **采集**：`ReplicationHub::replica_health_snapshot()` 每秒扫描在线 replica 的输出缓冲占比 `obuf_pct` 与 `ack_lag_secs`，写入 `rudis:metrics:repl_max_obuf_pct`、`rudis:metrics:repl_max_ack_lag_s` 与 Prometheus `/metrics`。
- **告警（`SLOW_REPLICA`）**：同一 replica **连续 5s** 满足 `obuf_pct >= 75%` 或（`ack_lag >= 10s` 且 `obuf >= 1 MiB`）时发单条带冷却 `WARN` 日志与告警。
- **自动保主**：Master 内存健康（`< 85%`）时绝不误杀；只有当 **Master 内存压力 ≥ 85%** 且慢 replica 连续 **3s** `obuf_pct >= 70%`（或 `obuf >= 16 MiB` 且 `ack_lag >= 5s`）时，自动调用 `disconnect_replica(worst.id)` **精准只断开这一个最慢节点**（30s 冷却），立刻释放输出缓冲保主不 OOM，健康 replica 全程零影响。

### 3.2 单核 CPU Steal 监测与动态核避让（`7fef716`，Issue #13）
Rudis 采用一 shard 绑一核的 shared-nothing 架构，当云上某物理核被邻居 VM 抢占时，单核 `steal%` 飙升会精准拖慢该 shard。
- **采集**：每个 shard 启动时登记自己的 Linux `tid` 与绑定核（`src/autoconfig.rs`）；`AUTOTUNE` 每秒解析 `/proc/stat` 每核 `steal` 增量（~5µs），输出 `rudis_autotune_cpu_max_steal_pct`。
- **告警与避让（`NOISY_NEIGHBOR_CORE`）**：连续 **5s** `steal >= 15%` 输出点名 `shard_id` / `cpu_id` 的告警；达到 **`>= 20%` 持续 5s** 时，在 `autoconfig` 允许的 `cpuset` 范围内（严守 cgroup/taskset 边界，排除 IRQ 保留核与已被占用的 shard 核）寻找 `steal <= 5%` 且至少干净 10 个百分点的空闲核，通过 `sched_setaffinity(2)` 把该 shard 平滑迁走（60s 防抖不横跳）；满核时只告警、绝不抢占其他健康 shard 的核。

### 3.3 慢磁盘 / AOF `fsync` 抖动自动降级（`431df12`，Issue #14）
- **采集**：在 `src/aof.rs` 记录 `file.sync_data()` 峰值耗时（`take_max_aof_fsync_ms`），并采样 Linux `/proc/pressure/io`（IO PSI `some avg10`）。
- **保护（`SLOW_DISK_IO`）**：连续 **3s** `aof_fsync >= 100ms` 或 `IO PSI >= 20%` 时触发告警，并自动开启 `no-appendfsync-on-rewrite yes` 保护前台延迟不被后台写盘拖垮。

以上全部指标均已接入 `deploy/monitoring/prometheus-alerts.yaml`、Helm `PrometheusRule` 与 `deploy/monitoring/grafana-dashboard.json`（Panels 11–12，`b143519`）。

---

## 4. 上游 Bug 挖掘与 CI 捕获的真实缺陷复盘

| 上游参考 | Rudis 审计结果 | 修复与 Commit |
|---|---|---|
| **Dragonfly #7913**（级联复制切换上游） | **抓到真实 Bug！** `PSYNC2` 路径调用了 `attach_to_new_master()` + `finish_full_resync()`，但新增的 `DFLY FLOW` 并行复制路径漏掉了这两步，导致 `M1 → R1 → R2` 切换上游 `M2` 时下游 `R2` 可能残留旧数据。 | 在 `DFLY FLOW` 两条分支补齐调用 + 补齐 `test_cascading_replication_upstream_switch_e2e`（`498dcb1`，**#11**）。 |
| **Valkey #4073**（损坏 Stream 共享 NACK） | Rudis 已拦截跨 consumer 共享 NACK，但单 consumer 内重复 PEL ID 会被静默覆盖，且存在空 consumer 名边界问题。 | 增加 `claimed` 集合校验与单 consumer 重复 PEL 拦截 + 单测（`498dcb1`，**#11**）。 |
| **Dragonfly #7912**（Redis Stack 模块迁移） | 遇到 `TYPE_MODULE_2` 或 `OP_MODULE_AUX` 会中断整个 RDB 加载。 | 新增 `CONFIG GET/SET rdb-skip-unsupported-modules yes|no`（默认 `no`）并在标准加载器与 `StreamingRdbDemuxer` 实现 `skip_module_2()`（`447708a`，**#9**）。 |
| **Valkey `CVE-2026-25243` / #3920** & **Dragonfly #7931** | 逐行审计 `src/redis_rdb.rs`：已严格拦截 `n < 254` 的 5 字节超长 zipmap 编码、采用 Rust 边界检查切片，并校验 Stream listpack `n > lp.len()` 与 `lp_count`。 | 确认天然免疫，无需打补丁。 |

此外 CI 还顺带帮我们抓出了两个非常隐蔽的真实并发/语义 Bug：
1. **`rebalance_slot_intra_node` 并发 `INCR` 命中空表竞态（`4e85ccb`）**：热点槽从 Shard 1 迁往 Shard 0 时，`DrainSlotKeys` 与 `SetSlotOwner` 之间未暂停单键命令，导致 Shard 1 上的并发 `INCR` 在空表上把计数器从 `1973` 重置为 `1`。通过在迁移窗口加入跨 shard 微暂停屏障（`set_client_pause` + `sync_slot_tables` + RAII 恢复）彻底根治。
2. **`cross-shard-strict` pipeline 快路径漏检（`7425ba5`）**：多命令 pipeline 走 `client_loop.rs` 批处理快路径时绕过了 `command.rs` 的 `cross_shard_strict()` 校验；补上一行 `|| cross_shard_strict()`（单次 Relaxed 原子读）后彻底修复，`staging` 与 `main` CI 5/5 全部转绿。

---

## 5. 已知局限与一键复现

- **客观局限与取舍**：
  - 单核 CPU Steal 动态核避让（`#13`）仅在允许的 `cpuset` 内存在空闲健康核时才迁移；如果所有允许核都已占满，只会告警而不强占其他分片的核。
  - 慢盘自动开启 `no-appendfsync-on-rewrite yes`（`#14`）是用重写期间略宽的持久化窗口换取前台 p99 延迟稳定（与 Redis 官方同名参数语义一致）。
  - Scenario 7 的 `LatencyProxy` 无需 root 权限即可在 CI 复现 TCP 高 RTT / 抖动与断连，但内核级乱序丢包仍需在特权环境配合 `tc netem` 测试。
- **一键本地复现（无需 root）**：
  ```bash
  cargo build --release
  # 全套 8 场景实时集群混沌工程套件（约 36 秒）
  python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis
  # 灰故障自愈与上游 Bug 审计单测 / E2E
  cargo test --lib test_slow_replica_alert_and_master_protection
  cargo test --lib test_noisy_neighbor_steal_alert_and_core_avoidance
  cargo test --lib test_slow_disk_io_alert_and_auto_degradation
  cargo test --lib corrupt_stream_shared_and_duplicate_pel_rejected
  cargo test --lib rdb_skip_unsupported_modules_flag_controls_module2_and_aux
  cargo test --test e2e_replication test_slow_replica_protect_master_keeps_healthy_replica_e2e -- --exact
  cargo test --test e2e_replication test_cascading_replication_upstream_switch_e2e -- --exact
  ```

---

*上一篇：[第 12 篇：无全局锁 Lua 沙箱、Streams、原生 JSON / 概率数据结构与流式增量 RDB](12-lua-streams-json-and-probabilistic-internals.md) | [系列目录](README.md)*
