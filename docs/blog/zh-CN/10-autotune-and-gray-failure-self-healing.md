> **语言：** [English](../10-autotune-and-gray-failure-self-healing.md) | **中文**

# 第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈

*《[Rudis 内部原理](README.md)》系列第 10 篇。*

> 对照代码阅读：源码导读[第 10 章](../../source-guide/10-autoconfig-autotune-and-ops.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景：为什么内存数据库在云上最怕“默认配置”和“灰故障”？

大多数传统内存数据库出厂时都带着一套非常保守的默认配置：不限制内存上限、不绑定 CPU 核心、不感知多路服务器的内存架构，也不带内置自监控。这背后的隐含前提是——团队里有一支专职 SRE 会为每台机器逐项调优。

但在现代多核云服务器与 Kubernetes 容器环境里，这套假设会在两个阶段接连失效：

1. **Day-0 启动误配**：
   - 把两个工作线程绑到同一物理核的 **SMT（同步多线程 / 超线程）**兄弟逻辑核上，会共享执行单元导致吞吐大打折扣；
   - 把主工作核盲目绑到网卡 **IRQ（硬件中断）**最繁忙的核上，网络收包中断会不断打断命令执行，拉爆长尾延迟；
   - 忽略容器 **cgroup（Linux 控制组，Docker/K8s 用来限制容器 CPU 与内存配额的内核机制）**的内存上限，按宿主机总内存估算容量，最终导致容器被内核静默 OOM 杀掉。
2. **Day-2 云上“灰故障”（Gray Failure）**：
   - 灰故障指的是“进程还活着、健康检查依然返回正常，但系统某个局部已经在拖垮全局”。典型例子包括：一个网络卡死的从节点（Replica）输出缓冲区越积越大，把主节点拖向 OOM；同宿主机上的“吵闹邻居”租户抢走了某一个虚拟核的大片算力；或者云盘突发抖动把磁盘刷盘（`fsync`）拖慢成百上千毫秒。

下面对比传统人工运维模式与 Rudis 内置自动驾驶运维层的差异：

| 运维维度 | 传统 Redis / Valkey | Dragonfly | Rudis（内置自动驾驶运维层） |
|---|---|---|---|
| **硬件拓扑与绑核** | 需手工配置 `taskset` 与 `numactl` | 需手工指定线程与亲和性 | **启动期自动探测** SMT、NUMA、IRQ 核与 cgroup 限额 |
| **开箱即用自监控** | 依赖外部 Exporter + Prometheus | 依赖外部 Prometheus 采集 | **内置 `TS.*` 时序指标键** + 原生 `/metrics` |
| **慢查询诊断** | 只记录命令与耗时，人工猜根因 | 记录慢日志 | **零热路径开销根因自动分类** + 结构化 JSON 诊断报告 |
| **云上灰故障自愈** | 需外部告警 + 人工介入或脚本 | 需外部运维体系介入 | **零配置三大自愈保护**：慢副本保主、CPU Steal 迁核、慢盘降级 |

---

## 2. 架构设计：从第一性原理保证“热路径零开销”

在亚毫秒级数据库里嵌入自监控与自愈系统，第一条铁律是**绝不能拖慢正常请求的执行路径**。Rudis 把全部运维逻辑严格隔离在三条“旁路”上：

```text
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 阶段 A：启动期一次性探测（src/autoconfig.rs）                       │
  │   扫描 SMT / NUMA / /proc/interrupts / cgroup v1&v2                 │
  │   ──► 隔离绑定物理核 + 预留网卡 IRQ 核 + 推导安全 maxmemory         │
  └─────────────────────────────────────────────────────────────────────┘

  ┌─────────────────────────────────────────────────────────────────────┐
  │ 阶段 B：独立低优先级后台线程 rudis-autotune（脱离 Shard 0 io_uring）│
  │   采集内部统计 + /proc/stat + Linux IO PSI                          │
  │   ├──► 写入内置 TS.* 指标键（src/timeseries.rs）与 Prometheus       │
  │   ├──► 闭环 AUTOTUNE（off | observe | suggest | auto）              │
  │   └──► 三大零配置灰故障自愈保护（慢副本 / CPU Steal / 慢磁盘）      │
  └─────────────────────────────────────────────────────────────────────┘

  ┌─────────────────────────────────────────────────────────────────────┐
  │ 阶段 C：仅慢命令触发（src/slowlog.rs，快命令 0 开销）               │
  │   耗时越过慢日志阈值时归因分类 ──► AUTOTUNE DIAGNOSE / REPORT JSON  │
  └─────────────────────────────────────────────────────────────────────┘
```

整套系统严守四条工程边界：
1. **多秒迟滞，拒绝误判**：所有告警与自动动作都采用多秒**迟滞（Hysteresis，要求异常持续若干秒而非单次毛刺才触发）**与多信号联合门控，瞬时波动绝不会触发踢副本或迁核。
2. **保主优先**：当某个慢副本或慢磁盘威胁节点稳定时，只精准隔离或降级故障组件，绝不连累健康节点。
3. **零新增配置负担**：灰故障保护直接复用现有配置（如 `maxmemory`、副本输出缓冲区上限与容器允许的 CPU 集合），开箱生效。
4. **内存严格封顶**：内置 1 秒粒度（保留最近 1 小时）与 1 分钟降采样（保留最近 24 小时）的环形指标缓冲区体积严格封顶，不会随运行时间增长。

---

## 3. 核心模块拆解

### 3.1 启动期硬件自动配置（`src/autoconfig.rs`）

默认开启 `--auto-configure` 时，Rudis 会在拉起分片线程前自动扫描宿主机与容器环境，生成最优拓扑方案：

| 探测维度 | 数据来源 | 自动动作 |
|---|---|---|
| **物理核 vs. 超线程** | `/sys/devices/system/cpu/` + 亲和性掩码 | 过滤掉超线程兄弟逻辑核，保证每个分片独占独立物理核。 |
| **NUMA 内存亲和** | Linux **NUMA**（多路服务器跨 CPU 节点访存更慢的架构）拓扑 | 单节点物理核充足时优先全部留在同一节点，并设置本地优先内存分配策略（`MPOL_PREFERRED`）。 |
| **网卡 IRQ 核预留** | `/proc/interrupts` | 识别硬件与网卡中断最繁忙的核心，预留给操作系统处理网络中断，不再盲目把 Shard 0 绑在 CPU 0。 |
| **容器 cgroup 配额** | cgroup v1 与 v2（`cpu.max`、`memory.max`） | 取宿主机与容器内存的较小值，预留系统页缓存与分配器碎片余量后推导安全 `maxmemory`。 |
| **网络与句柄上限** | 内核 `somaxconn` 与最大文件描述符限制 | 自动启用 `SO_INCOMING_CPU`（让连接落在接收其网络包的同一 CPU 核），并校验不安全的参数组合，同时始终尊重用户显式指定的合法参数。 |

### 3.2 内置 `TS.*` 自监控、闭环 `AUTOTUNE` 与慢查询诊断

- **内置的时序自监控（`src/timeseries.rs`）**：想知道“十分钟前命中率为什么掉了”，不必先搭一套 Prometheus + Grafana。监控与自动调优运行在独立的低优先级后台 OS 线程 **`rudis-autotune`** 上（完全脱离 Shard 0 的 `io_uring` 事件循环，避免周期性统计和 `/proc` 读取拖慢前台请求），每秒把吞吐、内存压力、淘汰速率、命中率、连接数、新增慢查询数、副本积压等指标写进内置的 RedisTimeSeries key（可用 `TS.GET`、`TS.RANGE` 查询），同时也暴露在 `/metrics` 上。
- **分四档的自动调优 `AUTOTUNE`（`src/autotune.rs`）**：`off`、`observe`（默认，只观察）、`suggest`（给出建议）、`auto`（自动生效）。每次调整后有冷却期，吞吐或延迟变差会自动回滚，所有操作都记在 `AUTOTUNE HISTORY` 里；同时通过 **`USER_OVERRIDDEN_PARAMS` 位掩码**记录用户经由 CLI 或 `CONFIG SET` 显式配置过的参数，确保自动调优绝不覆盖人工意图。`auto` 模式下，它既能按需加压，也能在负载回落后做**对称恢复（Symmetric Recovery）**：
  - 出现热点倾斜时，启用热点缓存和热槽均衡；
  - 动态调整跨分片邮箱的自旋阈值（`cross-shard-spin`），竞争消失后对称恢复回 `0`；
  - 内存紧张时开启自适应的 **LZF 字符串压缩**，并按内存水位动态收紧与回退 NVMe 下沉阈值（`tiered-offload-threshold`）。
- **不影响热路径的慢查询诊断（`src/slowlog.rs`）**：正常的快命令完全不做分类；只有超过慢日志阈值的命令，才会被打上原因标签，例如全表扫描（`O_N_FULL_SCAN`）、载荷过大、Lua 脚本耗时、跨分片多 key、内存淘汰压力、高并发争用、事件循环停顿等。`AUTOTUNE REPORT` 会导出一份结构化的 JSON，包括硬件拓扑、近期趋势、当前告警和慢查询原因的分布，人可以看，自动诊断的 Agent 也可以直接读。

### 3.3 三大零配置云上灰故障自愈保护

1. **慢副本背压 → 自动保主（Protect-Master）**：
   - 后台每秒采样所有在线副本的输出缓冲区占比与确认延迟。当主节点内存还很健康时，即使出现慢副本也只发告警、绝不误踢；一旦主节点内存告急且最慢副本持续积压，Rudis 只精准断开**那一个最慢副本**（带防抖冷却），立刻释放输出缓冲区保住主节点，同时保持其余健康副本不受丝毫影响。
2. **单核云宿主机 CPU Steal → 动态核避让**：
   - **CPU Steal** 指云主机虚拟 CPU 因为宿主机虚拟化层把物理核分给了其他租户而被迫空等的时间比例。在 thread-per-core 引擎里，哪怕只有一个核遇到吵闹邻居，也会拖垮该分片上所有请求的长尾延迟。
   - 后台每秒读取 `/proc/stat` 里各个核的 steal 时间。如果某个分片所在的核持续被严重抢占，而容器允许使用的 `cpuset` 里还有空闲的干净核（不包括留给中断的核和其他分片的核），Rudis 就用 `sched_setaffinity` 把这个分片移到干净的核上，并设置冷却期，避免来回迁移。
3. **慢磁盘与 Linux IO PSI → 自动降级**：
   - **Linux PSI（Pressure Stall Information）**是内核提供的指标，表示任务因为等待磁盘 I/O 而停顿的时间比例。后台同时看 AOF 的 `fsync` 最长耗时和 `/proc/pressure/io`。确认磁盘持续变慢后，Rudis 发出告警，并自动打开端到端生效的 `no-appendfsync-on-rewrite`，在后台重写 AOF 期间保护前台请求的尾延迟；待磁盘连续健康 **60 秒**后，自动将该开关恢复原状。

### 3.4 连接风暴限流与 `O(N)` `KEYS` 扫描预算护栏

除了云基础设施层的灰故障，业务侧的两类突发事故同样容易瞬间打爆延迟：客户端集群闪断后的**重连风暴**（Connection Storm），以及误在生产大库上执行的 **`KEYS *`** 全表扫描。Rudis 在连接接入层与分片扫描路径内置了两道可热更新的运行期护栏（支持 `CONFIG SET` 动态生效）：

- **连接风暴限流**（`max-new-conns-per-sec`）：在 `accept` 入口对每秒新建 TCP 连接数做令牌桶限速（默认 `0` 表示不限制），防止上游微服务重启风暴把事件循环 CPU 和文件描述符瞬间打满，保障已建立长连接的前台读写延迟稳定。
- **`O(N)` `KEYS` 扫描预算护栏**（`max-keys-scan-limit`）：为 `KEYS` 命令设置单次最大扫描键数上限（默认 `0` 表示不限制）。一旦遍历计数越过预算，命令立即中止并返回 `-ERR KEYS scan limit exceeded`，避免单条误操作阻塞整个分片事件循环，同时引导调用方改用增量 `SCAN`。

### 3.5 自然语言 / AI 智能运维：内置 MCP 服务端（`src/mcp.rs`）

有了结构化的自监控与诊断数据后，下一步是让值班工程师无需背诵几十条 `INFO` / `SLOWLOG` / `AUTOTUNE` 子命令，直接用自然语言排查线上问题。Rudis 在主进程内建了原生 **Model Context Protocol**（MCP）服务端（`src/mcp.rs`，完整接入指南见 [`docs/ops-mcp-guide.md`](../../ops-mcp-guide.md)），除数据面工具外专门暴露 **7 大智能运维排障工具**：

| 工具名 | 职责与零跳诊断能力 |
|---|---|
| `rudis_diagnose_all` | 一键全链路体检（AutoTune 告警、慢日志、热点、TSDB 基数、错误链路、复制延迟与 CDC），输出 `HEALTHY` / `WARN` / `CRITICAL` 与处置建议 |
| `rudis_inspect_hotspots` | 查看 `hot-key-cache`、`hot-slot-rebalance` 状态与实时 `HOTKEYS` 热点分布 |
| `rudis_inspect_slowlog` | 返回近期慢日志并附带 AutoTune 慢查询根因分类与优化建议 |
| `rudis_inspect_memory` | 汇总 `MEMORY DOCTOR` / `MEMORY STATS`、分配器水位与 TSDB Top-K 基数爆炸排障 |
| `rudis_inspect_observability` | 传入 `trace_id` 时直接执行三合一 Span + Log + Metric 关联，否则返回可观测性健康概览 |
| `rudis_inspect_cdc_and_replication` | 检查在线副本延迟、输出缓冲压力（`obuf_pct`）、背压状态与原生 CDC 订阅进度 |
| `rudis_safe_remediate` | **人机协同安全调优**：默认 `dry_run: true` 仅返回变更预览，严格限定 9 个可逆运行参数白名单（含 `hot-key-cache`、`string-compression`、`max-new-conns-per-sec`、`max-keys-scan-limit`、`obs-tail-sample-rate-pct` 等），永久拦截 `FLUSHALL`、`SHUTDOWN`、`ACL`、`requirepass`、`maxmemory` 等高危操作 |

整套运维 MCP 零外部 Sidecar，开箱支持三种接入方式：
1. **原生 RESP 协议**：通过 `MCP.TOOLS`、`MCP.CALL`、`MCP.RPC` 直接在 `redis-cli` 或任意 Redis 客户端调用；
2. **标准 MCP Streamable HTTP**：开启 `--metrics-port` 后直接暴露 **`POST /mcp`**（JSON-RPC 2.0），可供 Cursor、Gemini CLI、语音或聊天机器人后端直连；
3. **零依赖 stdio 桥接脚本**：仓库内置纯 Python 标准库脚本 **`scripts/rudis_mcp_stdio.py`**，三分钟即可接入 **Claude Desktop**、**Cursor**、**Windsurf** 或 **Gemini CLI**。

---

## 4. 坦诚权衡与适用边界

1. **自适应 LZF 压缩的 CPU 交换比**：在内存充裕时常开压缩并不划算，会增加一定的 CPU 编解码开销；因此 `AUTOTUNE` 只在内存压力触及高水位时才自动开启，用少量 CPU 换取大幅内存释放。
2. **动态核避让的前提**：只有当容器或宿主机分配的 `cpuset` 里确实有富余的干净空闲核时，CPU Steal 避让才会执行迁核；如果所有允许的核心都已经被分片占满，Rudis 只会精确告警，绝不会抢占其他分片的核心。
3. **慢磁盘降级的持久性权衡**：自动开启 `no-appendfsync-on-rewrite` 会在慢盘日志重写窗口内略微放宽宕机持久性保证，以换取前台服务不被磁盘拖死；对金融级强持久场景，可将 `AUTOTUNE` 保持在 `observe` 或 `suggest` 模式。

---

## 5. 实测数据与复现

### 5.1 自适应 LZF 字符串压缩实测（100,000 × ~1 KiB 真实 JSON，4 线程，Release 构建）

| 模式 | `used_memory` (MiB) | RSS (MiB) | `SET 100K` (s) | `GET 10K` (ms) | 相对基线变化 |
|---|---:|---:|---:|---:|---|
| `string-compression no`（默认） | 106 | 134 | 0.721 | 46.2 | 基线 |
| `string-compression yes`（`auto` 内存 >= 80% 触发） | **20.3** | **47.8** | 0.810 | 49.9 | **内存 −80.8%，RSS −64.4%，CPU +8–12%** |

### 5.2 三大云上灰故障自愈实测（Release 集群验证）

| 保护机制 | 触发条件与注入故障 | 自动动作 | 响应耗时 (s) | 冷却期 (s) |
|---|---|---|---:|---:|
| **慢副本保主** | 主节点内存 >= 85%，健康副本 + 卡死 TCP 副本持续积压 3 s | 仅断开最慢副本；健康副本零影响 | **0.20–0.40** | 30 |
| **单核 CPU Steal 避让** | 单分片核心持续 5 s `steal >= 20%`，且存在干净空闲核（`<= 5%`） | 通过 `sched_setaffinity(2)` 迁核 | **5.0** | 60 |
| **慢磁盘自动降级** | 持续 3 s `aof_fsync >= 100 ms` 或 IO PSI `>= 20%` | 触发 `SLOW_DISK_IO`；开启 `no-appendfsync-on-rewrite yes`（磁盘健康 60 s 后自动恢复） | **3.0** | 60（恢复） |

*注：内部自监控环形缓冲区总内存严格封顶在 `< 512 KiB`；三类灰故障指标均已预接入 `deploy/monitoring/prometheus-alerts.yaml` 与 Grafana 仪表盘。*

### 5.3 本地复现

```bash
cargo build --release
# 验证三大灰故障自愈保护（单元测试 + 真实复制 E2E）
cargo test --lib test_slow_replica_alert_and_master_protection
cargo test --lib test_noisy_neighbor_steal_alert_and_core_avoidance
cargo test --lib test_slow_disk_io_alert_and_auto_degradation
cargo test --test e2e_replication test_slow_replica_protect_master_keeps_healthy_replica_e2e -- --exact
# 验证 7 大运维 MCP 工具（RESP + HTTP POST /mcp）与限流/扫描护栏
cargo test --test e2e_ops_mcp
```

---

*上一篇：[第 9 篇：消息与流处理 — Thread-per-Core Pub/Sub、Streams 与原生 Kafka 网关](09-pubsub-streams-and-kafka-gateway.md) · [返回系列目录](README.md) · 下一篇：[第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验](11-cloud-native-s3-k8s-operator-and-dx.md)*
