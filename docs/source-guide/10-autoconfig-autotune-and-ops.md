# 第 10 章：硬件自配置、Auto-Tune 闭环与灰故障自愈

> **本章回答的问题**
>
> 1. 启动时怎样根据 CPU 拓扑、NUMA 和网卡中断决定 Shard 数量和绑核方案？
> 2. 每秒一次的自动调优循环怎样采集、判断、执行动作，又为什么不在持锁时执行副作用？
> 3. 慢副本、CPU steal、慢磁盘三种灰故障分别怎样检测和处理？
> 4. `rudis doctor` 怎样探测实例，又怎样对输出的配置脱敏？
> 5. AI 运维客户端怎样通过内置 7 工具 Ops MCP、Streamable HTTP `POST /mcp` 与零依赖 `stdio` 桥接安全诊断并执行白名单修复？
> 6. 面对连接风暴与全库 `KEYS` 扫描，Rudis 怎样在 `accept` 路径与平铺哈希表扫描层实施无锁限流与预算保护？
> 7. Serverless 模式怎样在单进程内完成多租户 6 字节命名空间隔离、Scale-to-Zero 分段冻结/懒加载与基于 Fencing Epoch 的亚秒级跨节点接管？
>
> **配套阅读**：建议先读[博客第 10 篇](../blog/zh-CN/10-autotune-and-gray-failure-self-healing.md)、[博客第 11 篇](../blog/zh-CN/11-cloud-native-s3-k8s-operator-and-dx.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/autoconfig.rs`（约 850 行）：`/sys`、`/proc` 与 cgroup v1/v2 硬件探测、SMT 物理核去重与 NUMA 紧凑绑核规划、`MPOL_PREFERRED` 本地内存策略与运行期 `sched_setaffinity` 在线迁核
> - `src/autotune.rs`（约 2,990 行）：1 秒/1 分钟有界环形缓冲区、10+ 类迟滞告警、`off/observe/suggest/auto` 闭环调优、慢查询零热路径根因分类、三类灰故障自愈与 `AUTOTUNE` 命令族 / Prometheus 导出
> - `src/doctor.rs`（约 360 行）：`rudis doctor` 宿主机与在线实例体检、`rudis support-bundle` 诊断信息收集与敏感字段脱敏
> - `src/mcp.rs`（约 2,100 行）、`src/telemetry.rs`、`scripts/rudis_mcp_stdio.py`：内置 7 工具 Ops MCP 诊断与白名单自愈套件、Streamable HTTP `POST /mcp` 端点与零依赖 `stdio` 桥接
> - `src/server.rs`、`src/connection/mod.rs`、`src/connection/config.rs`、`src/table/flat.rs`：连接风暴无锁秒窗限流（`max-new-conns-per-sec`）与 O(N) `KEYS` 扫描预算护栏（`max-keys-scan-limit`）
> - `src/serverless.rs`（约 5,520 行）：多租户 Serverless 引擎（Phase 1 6 字节二进制命名空间 / SHA-256 Bearer 认证 / QPS 与内存配额 / Upstash 兼容 HTTP REST、Phase 2 Scale-to-Zero 分段快照 / 懒加载 / Single-Flight 唤醒、Phase 3 `RWL1`+CRC32 组提交 WAL / `lease.json` Fencing Epoch / `TENANT.TAKEOVER` 跨节点故障切换）

---

## 一、文件职责与完整流程

运维自治这一层覆盖三个阶段：**启动前**（自动配置）、**运行中**（自动调优与灰故障自愈）、**排障时**（诊断工具）。模块之间通过全局的只读快照（`OnceLock`）和简单的原子变量交换信息，对核心读写路径不加锁，开销可以忽略。

### 1. `src/autoconfig.rs`：根据硬件决定资源规划

把宿主机和容器的硬件情况，换算成适合“每核一线程”的资源规划，并在运行时提供把 Shard 迁到别的核的能力。

1. **探测硬件拓扑和容器配额。**
   - 先调高 `RLIMIT_NOFILE`，避免连接多时 `accept` 报 `EMFILE`。
   - 结合进程当前的 CPU 亲和掩码，依次读取 `/sys/devices/system/cpu/*/topology`、`/sys/devices/system/node/node*/cpulist`、`/proc/interrupts`、`/proc/meminfo`，以及 cgroup v2/v1 的内存和 CPU 配额。
   - 按 `(package_id, core_id)` 把同一物理核上的超线程（SMT）合并成一个 `PhysicalCore`（以编号最小的逻辑核为代表）。原因是两个 Shard 如果绑在同一物理核的两个超线程上，会争用 ALU 和 L1/L2 缓存，尾延迟抖动很严重。
2. **给中断预留核，按 NUMA 紧凑地选核。** 网卡和 NVMe 的硬件中断通常集中在 CPU 0 或少数几个核上。`compute_auto_config` 的做法：
   - 按 `/proc/interrupts` 里的中断次数从多到少，挑出最“吵”的 1–4 个物理核，留给内核网络栈；
   - 然后按三级优先级选核：一个 NUMA 节点放得下所有 Shard，就全放在这个节点上，避免跨 CPU 插槽访问远端内存；放不下，就一个节点一个节点地填满；只有用户明确要求的线程数超过物理核数时，才依次用上预留给中断的核和超线程兄弟核。
   - 同时算出建议的 `maxmemory`（物理内存的 70%/80%/85%）和 `tcp_backlog`，存进全局只读的 `OnceLock<AutoConfigPlan>`。
3. **本地内存策略，以及在线迁核。** 每个 Shard 线程启动后，用 `SYS_gettid` 取得自己的内核线程 ID，连同初始核号登记到全局 `SHARD_PINS`；再调用 `SYS_set_mempolicy(MPOL_PREFERRED)`，让内存优先从本地 NUMA 节点分配。运行中如果需要躲开“吵闹的邻居”，Shard 0 可以调用 `migrate_shard_to_cpu`，通过 `sched_setaffinity(tid, ...)` 把受影响的 Shard 挪到一个干净的空闲核上，不需要停服，也不用重建事件循环。

### 2. `src/autotune.rs`：自动调优与灰故障自愈

运行在独立的低优先级后台 OS 线程 `rudis-autotune` 里（与数据面事件循环完全解耦，避免读取 `/proc` 拖慢 Shard 0 请求），提供四项能力：自监控、闭环调参、慢查询诊断、灰故障自愈。

1. **每秒一轮，分三步；历史数据有上限。**
   - 工作模式是 `Off` / `Observe` / `Suggest` / `Auto` 之一，存在一个全局的 `AtomicU8` 里。`Off` 时只做一次 `Relaxed` 原子读就返回。
   - 每秒的 `tick_1s` 严格分三步：先在**不持锁**的情况下采集原子计数器和 `/proc/stat`、`/proc/pressure/io`；再拿 `STATE` 锁计算差值、做决策；最后**先释放锁**，再执行对外的动作（断开从库、迁核、写内置的 `TS.*` 时序数据）。这样就不会和其他模块的锁形成循环等待。
   - 所有历史数据都用固定容量的 `VecDeque` 保存：3,600 条秒级数据、1,440 条分钟级数据、256 条告警、256 条调优记录、128 条慢查询诊断。常驻内存不到 1 MB。
2. **自动识别和处理三类灰故障。**
   - **慢从库拖累主库**：平时只在从库输出缓冲达到上限的 75% 时告警。当主库内存使用 ≥ 85%，并且最慢的从库输出缓冲 ≥ 70%（或积压 ≥ 16 MiB 且 ACK 落后 ≥ 5 秒），这种状态持续 3 秒，就只断开这一个最慢的从库，保护主库和其他健康的从库。
   - **磁盘变慢**：同时看两个信号——AOF 单次 `fsync` ≥ 100 毫秒，以及内核 IO PSI 的 `avg10` ≥ 20%。持续 3 秒后，自动开启 `no-appendfsync-on-rewrite`，避免 AOF 重写时的刷盘拖慢前台写入。
   - **吵闹的邻居（CPU steal）**：从 `/proc/stat` 计算每个核的虚拟化 `steal%`。某个核连续 5 秒 ≥ 15% 时告警；≥ 20% 并且存在健康的空闲核（`steal <= 5%`，且比当前核至少低 10 个百分点）时，调用 `migrate_shard_to_cpu` 迁移。护栏是：每轮最多迁一个核，同一个核 60 秒内不再迁。
3. **五项闭环调参、用户覆盖保护、对称恢复与慢查询诊断。**
   - 在 `Suggest`/`Auto` 模式下，带迟滞和冷却时间地调整五项参数：热点 key 缓存（`hot-key-cache`）、热点槽均衡（`hot-slot-rebalance`）、跨核自旋（`cross-shard-spin`）、字符串压缩（`string-compression`），以及分层存储的卸载阈值（`tiered-offload-threshold`）。
   - 全局 `USER_OVERRIDDEN_PARAMS`（`AtomicU32` 位图）记录用户显式配置过的参数：一旦通过 `CONFIG SET` 手动设定，对应位即被置位，Auto-Tune 会尊重用户选择而不再自动覆盖。
   - 支持**对称恢复（symmetric recovery）**：当高内存压力、慢磁盘或跨核热点持续回落到安全区间并满足迟滞周期后，Auto-Tune 会把此前自动开启或调优的参数（如 `no-appendfsync-on-rewrite`、`tiered-offload-threshold`、`cross-shard-spin` 等）平滑回滚回常态配置，避免单向降级永久滞留。
   - 慢查询根因分类只在命令进入 `slowlog` 时才运行，不影响正常命令。它能归纳出 7 类常见原因并给出操作建议。
   - 对外提供 `AUTOTUNE` 命令族、JSON 报告，以及 Prometheus `/metrics` 指标。

### 3. `src/doctor.rs`：诊断工具

`main.rs` 一开始就把这类子命令分流出来，执行完直接退出。它不启动 `monoio`，也不依赖任何外部 Redis 客户端库，所以在出故障的机器或极简的容器里也能马上用。

1. **`rudis doctor`：检查环境和在线实例。** 检查操作系统和 CPU、内核是否支持 `io_uring`、`RLIMIT_NOFILE` 的软上限、`vm.overcommit_memory` 和透明大页（THP）的设置。除非指定 `--no-connect`，还会用标准库的 `TcpStream` 发送 RESP2 的 `PING`、`INFO`、`SLOWLOG LEN`，检查在线实例的健康状况。
2. **`rudis support-bundle`：一键导出诊断包。** 收集宿主机信息、`INFO ALL`、`SLOWLOG GET 20`、`LATENCY LATEST` 和 `CONFIG GET *`，经过 `redact_config_output` 把密码和 S3 URI 脱敏后，写进一个诊断文件，便于离线排查。

### 4. `src/mcp.rs`、`src/telemetry.rs` 与 `scripts/rudis_mcp_stdio.py`：Ops MCP 7 工具套件与多传输接入

为了把上述诊断与调优能力直接暴露给 AI 运维助手，Rudis 在内置 MCP 引擎中加入了 7 个专用 Ops 工具（与 11 个数据面工具合计 18 个，由 `builtin_mcp_tools` 统一声明）：

1. **7 个运维工具与进程内零跳执行。** `try_execute_ops_tool` 在进程内直接聚合各子系统状态，无需额外网络往返：
   - `rudis_diagnose_all`：一站式体检，支持按 `all` / `latency` / `memory` / `hotspots` / `replication` / `observability` 聚焦，汇总 AutoTune 告警、慢日志、热点键、TSDB 基数、观测健康度与复制状态，生成结构化结论与建议；
   - `rudis_inspect_hotspots`、`rudis_inspect_slowlog`、`rudis_inspect_memory`、`rudis_inspect_observability`、`rudis_inspect_cdc_and_replication`：分域深查工具；
   - `rudis_safe_remediate`：受严格白名单 `SAFE_REMEDIATE_ALLOWLIST` 约束的在线修复工具，仅放行 9 个可逆运行时参数（`hot-key-cache`、`hot-slot-rebalance`、`string-compression`、`autotune-mode`、`no-appendfsync-on-rewrite`、`cross-shard-spin`、`max-new-conns-per-sec`、`max-keys-scan-limit`、`obs-tail-sample-rate-pct`），支持 `dry_run` 预演，永久拒绝 `FLUSHALL`、`SHUTDOWN`、`ACL`、`requirepass` 等破坏性或高危操作。
2. **Streamable HTTP `POST /mcp` 端点。** `src/telemetry.rs` 的 `serve_metrics_conn` 在监控端口上直接挂载 `POST /mcp`（限制请求体不超过 1 MiB，同时兼容 `Content-Length` 与 `Transfer-Encoding: chunked`），调用 `handle_mcp_jsonrpc_http_async`。内部分发器 `dispatch_mcp_jsonrpc_http` 会就地响应 `initialize`、`ping`、`tools/list` 以及全部 7 个 Ops 工具；对于 11 个数据面工具或非 `dry_run` 的 `CONFIG SET` 修复请求，则通过 `forward_mcp_rpc_loopback_async` 封装为 RESP2 `MCP.RPC` 经本地回环送入分片执行路径。
3. **零依赖 `stdio` 桥接。** 针对仅支持本地 `stdio` 传输的桌面或终端 MCP 客户端，`scripts/rudis_mcp_stdio.py` 提供纯 Python 标准库桥接：逐行读取 stdin 的 JSON-RPC 2.0 请求，编码为 RESP2 `MCP.RPC <json>` 发往 Rudis，并把返回结果写回 stdout（按规范自动静默无 `id` 的 JSON-RPC 通知）。

### 5. 连接风暴限流与 O(N) `KEYS` 扫描预算保护

针对生产环境两类高频雪崩场景，Rudis 在接入层与存储扫描层加入了两个默认关闭（值为 `0`）、可随时通过 `CONFIG SET` 或 `rudis_safe_remediate` 热开启的轻量护栏：

1. **连接风暴无锁秒窗限流（`src/server.rs`）。** 全局原子阈值 `MAX_NEW_CONNS_PER_SEC`（配置项 `max-new-conns-per-sec`）配合单调时钟秒窗口 `CONN_RATE_WINDOW_SEC` 与计数器 `CONN_RATE_WINDOW_COUNT`，在 `try_admit_new_connection_at` 中用一次 CAS 完成跨秒滚窗和原子递增。明文与 TLS 的 `accept` 协程在 `try_admit_new_connection()` 返回 `false` 时，先异步退避 1 毫秒再调用 `try_admit_new_connection_retry()` 复检（不重复累加 `CONN_STORM_THROTTLED_TOTAL`），仍超限则直接丢弃连接，防止短连接风暴耗尽文件描述符与事件循环预算。
2. **O(N) `KEYS` 扫描预算护栏（`src/table/flat.rs`、`src/connection/mod.rs`、`src/connection/config.rs`）。** 全局原子上限 `MAX_KEYS_SCAN_LIMIT`（配置项 `max-keys-scan-limit`）约束单次 `KEYS <pattern>` 访问的条目数。`RudisFlatTable::keys_matching_bounded` 遍历各段条目时累计 `scanned`，一旦 `limit > 0 && scanned >= limit` 立即提前返回 `(res, true)`，由 `RudisFlatTable::keys_matching` 累加 `KEYS_SCAN_GUARD_TRIPS` 指标，避免误执行 `KEYS *` 造成单分片长尾抖动。

### 6. `src/serverless.rs`：多租户 Serverless 模式（Phase 1–3）

`src/serverless.rs` 在同一二进制内实现了三阶段 Serverless 缓存架构，核心由按端口隔离的 `TenantRegistry` 统管：

1. **Phase 1（命名空间、认证配额与 HTTP REST）。** 每个租户的键自动编码为 6 字节前缀 `[0xFE, tid_be4, 0x00]`（`encode_tenant_key` / `decode_tenant_key`）。`handle_http_rest_async` 挂载于监控端口，支持 Upstash 兼容的 `POST /` 与 `POST /pipeline`：先用 `hash_token` + 常量时间 `ct_eq_32` 校验 Bearer Token 与只读 RBAC（`401`/`403`），再过 `QpsTokenBucket`（`429`）与内存配额（`507`），并将计量写入无锁 `TenantMeter`。
2. **Phase 2（Scale-to-Zero、懒加载与 Single-Flight）。** `TENANT.FREEZE`（`freeze_tenant_async`）将租户键按 256 键分块扫描并写入 `manifest.json` + `RKI1` `key_index.bin` + 64 KiB GZIP `data_blocks.bin`，释放热内存；唤醒时 `ensure_tenant_awake` 通过 `WakeupCoordinator` 合并并发冷请求为单次加载，`ColdHydrationState` 维护按需水合的 `stubs` 与防止覆盖前台写入的 `dirty_keys`。
3. **Phase 3（共享组提交 WAL、Fencing Epoch 与跨节点接管）。** 写命令批量刷为带 CRC32 校验的 `RWL1` 段文件（`encode_wal_segment` / `flush_wal_segment`，支持 `TENANT.FLUSHWAL` 与 `SYNC_WAL yes`）。所有写与刷盘路径均调用 `check_fencing_lease` 核对共享目录的原子 `lease.json`：发现更高 epoch 时旧节点立即自降级为 `TenantState::Fenced` 并返回 HTTP `409 FENCED_EPOCH`。故障切换时，备节点执行 `TENANT.TAKEOVER`（`takeover_tenant_async`）CAS 推进 epoch、恢复最新快照并顺序重放其后的 `RWL1` WAL 段。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/autoconfig.rs:L85-L105` | `parse_cpu_list` | 解析 Linux CPU 列表语法（如 `"0-3,8,10-11"`）并去重排序 |
| `src/autoconfig.rs:L202-L329` | `read_irq_counts_per_cpu` / `detect_hardware_topology` | 读取 `/proc/interrupts`、`/sys`、cgroup 构建物理核与 NUMA 拓扑 |
| `src/autoconfig.rs:L353-L531` | `compute_auto_config` | IRQ 核预留、三阶 NUMA 紧凑绑核、线程数与 `maxmemory` 预算规划 |
| `src/autoconfig.rs:L556-L623` | `raise_nofile_limit` / `apply_numa_local_mempolicy` | 抬升 `RLIMIT_NOFILE`；为 Shard 设置 `MPOL_PREFERRED` NUMA 策略 |
| `src/autoconfig.rs:L664-L745` | `register_shard_pin` / `migrate_shard_to_cpu` | `SYS_gettid` 登记 Shard 线程并支持 `sched_setaffinity` 在线迁核 |
| `src/autotune.rs:L513-L641` | `tick_1s` | `rudis-autotune` 后台线程每秒闭环入口：锁外采集 → 锁内评估 → 锁外执行自愈与 TS 写入 |
| `src/autotune.rs:L646-L1287` | `ingest_and_evaluate` | 1s/1m 降采样、迟滞告警、慢副本/慢磁盘自愈与 5 项闭环调优 |
| `src/autotune.rs:L1291-L1489` | `parse_proc_stat_cpu_steal` / `evaluate_cpu_steal` | 解析 `/proc/stat` 计算每核 `steal%` 并触发吵闹邻居避让迁核 |
| `src/autotune.rs:L1646-L1796` | `classify_slow_command` / `record_slow_diagnosis` | 挂在慢日志旁路的 7 类根因分类器（零热路径开销） |
| `src/autotune.rs:L1831-L2136` | `render_json_report` / `run` | `AUTOTUNE REPORT` JSON 导出与 7 个 `AUTOTUNE` RESP2 子命令 |
| `src/doctor.rs:L9-L227` | `run_doctor` / `run_support_bundle` | `rudis doctor` 宿主机/实例体检与 `rudis support-bundle` 导出 |
| `src/doctor.rs:L273-L342` | `send_resp_command` / `redact_config_output` | 极简同步 TCP RESP2 探测与 `CONFIG GET *` 敏感配置脱敏 |
| `src/mcp.rs:L18-L28` | `SAFE_REMEDIATE_ALLOWLIST` | AI 安全自愈白名单：仅允许 9 个可逆运行时参数，封锁破坏性命令 |
| `src/mcp.rs:L697-L1262` | `try_execute_ops_tool` | 7 个 Ops MCP 工具进程内零跳执行引擎（全量体检、分域巡检与白名单修复） |
| `src/mcp.rs:L1381-L1465` | `dispatch_mcp_jsonrpc_http` | Streamable HTTP JSON-RPC 2.0 分发：就地响应协议/Ops 工具，回环转发数据面工具 |
| `src/mcp.rs:L1604-L1611` | `handle_mcp_jsonrpc_http_async` | 供 `src/telemetry.rs` `POST /mcp` 调用的异步 MCP HTTP 处理入口 |
| `src/server.rs:L104-L127` | `try_admit_new_connection_at` | 连接风暴无锁秒窗限流核心：CAS 滚窗、原子计数与限流指标统计 |
| `src/table/flat.rs:L1295-L1328` | `keys_matching_bounded` / `keys_matching` | 平铺哈希表有界 `KEYS` 扫描与 `KEYS_SCAN_GUARD_TRIPS` 触发统计 |
| `src/serverless.rs:L444-L463` | `WakeupCoordinator` / `ColdHydrationState` | Single-Flight 冷启动排队队列、按需懒加载 stub 与 `dirty_keys` 写保护 |
| `src/serverless.rs:L729-L1179` | `TenantRegistry` | 租户注册表、SHA-256 Token 索引与命名空间/配额管理 |
| `src/serverless.rs:L2129-L2154` | `encode_wal_segment` | 组提交 `RWL1` 二进制 WAL 段编码与 CRC32 校验 |
| `src/serverless.rs:L2288-L2310` | `check_fencing_lease` | 原子 `lease.json` Fencing Epoch 校验与旧节点自降级 `FENCED` |
| `src/serverless.rs:L2464-L2646` | `takeover_tenant_async` | `TENANT.TAKEOVER` 跨节点故障接管：CAS 推进 epoch、载入快照并重放 WAL |
| `src/serverless.rs:L4883-L5198` | `handle_http_rest_async` | Upstash 兼容 HTTP REST `POST /` 与 `POST /pipeline` 异步入口 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：`compute_auto_config` — IRQ 核预留与三阶 NUMA 紧凑绑核

**源码位置**：`src/autoconfig.rs:L388-L415` & `src/autoconfig.rs:L447-L474`（节选）

```rust
    // 1. 挑出最吵的硬件中断核（网卡/NVMe IRQ）让给内核：
    //    先按 irq_count 降序，再按 logical_cpu 升序（无中断统计时默认避开 CPU 0）。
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
    // ... 按 NUMA 节点分组后过滤掉已预留的 IRQ 核，再按可用物理核数降序排列各节点池 ...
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

    // 2. 三阶降级选核策略：
    let mut pinned_cpus = Vec::with_capacity(num_shards);
    if let Some((_, best_node_cpus)) = numa_worker_pools
        .iter()
        .find(|(_, cpus)| cpus.len() >= num_shards)
    {
        // 第一优先级（完全 NUMA 本地）：一个节点装得下所有 Shard，就不会跨 Socket 访问远端内存。
        pinned_cpus.extend_from_slice(&best_node_cpus[..num_shards]);
    } else {
        // 第二优先级：跨节点整块紧凑填充，最大化核间缓存亲和。
        for (_, cpus) in &numa_worker_pools {
            for &cpu in cpus {
                if pinned_cpus.len() < num_shards {
                    pinned_cpus.push(cpu);
                }
            }
        }
        // 第三优先级（超额兜底永不 panic）：若用户显式传了超出物理核数的 --threads，
        // 先回退借用预留 IRQ 核，最后才启用 SMT 兄弟超线程（skip(1) 跳过已用主核）。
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

### 片段 2：`tick_1s` — 锁外采集、锁内评估、释放锁后执行副作用

**源码位置**：`src/autotune.rs:L513-L558` & `src/autotune.rs:L613-L640`

```rust
pub fn tick_1s(base_port: u16, num_shards: usize) {
    // AutotuneMode 带 #[repr(u8)] 存在全局 AtomicU8 里：Off 模式下一次 Relaxed 读直接短路。
    let mode = autotune_mode();
    if mode == AutotuneMode::Off {
        return;
    }
    // 阶段 1（锁外采集）：所有原子计数与 /proc/stat、/proc/pressure/io 文件读取都在锁外完成，
    // 避免阻塞并发查询 AUTOTUNE STATUS 或 Prometheus /metrics 的线程。
    let ts = unix_now_secs();
    let (ops_per_sec, _, _) = crate::server_stats::instantaneous();
    let tier = crate::tiering::get_tier_stats(base_port);
    let used_memory_bytes = tier.real_used_total(None).max(0) as u64;
    let maxmemory_bytes = crate::tiering::get_max_memory(base_port);
    // ... 读取慢日志、连接数、复制状态与 /proc 灰故障指标 ...
    let aof_fsync_ms = crate::aof::take_max_aof_fsync_ms();
    let io_psi_permille = read_io_psi_avg10_permille();

    // 防御性算术：saturating_mul 防乘法溢出，checked_div 在 maxmemory==0（不限内存）时安全归零。
    let mem_pressure_permille = used_memory_bytes
        .saturating_mul(1000)
        .checked_div(maxmemory_bytes)
        .map_or(0, |v| v.min(u16::MAX as u64) as u16);

    // 阶段 2（持 OnceLock<Mutex<AutotuneState>> 锁做纯内存评估）：
    let mut st = state().lock();
    // ... 用 saturating_sub 计算 1 秒增量并构造 136B Copy 的 MetricSample ...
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
    // 关键并发规范：显式 drop(st) 释放 STATE 锁后再调用外部模块！
    // 否则带着 STATE 锁去拿复制中心锁或 SHARD_PINS 锁，极易与其他路径形成 AB-BA 死锁。
    drop(st);

    // 阶段 3（锁外执行副作用与自监控时序落库）：
    if let Some(replica_id) = disconnect_slow_id {
        let _ = crate::replication::get_replication_hub(base_port).disconnect_replica(replica_id);
    }
    if let Some((shard_id, _old_cpu, new_cpu)) = migrate_shard {
        let _ = crate::autoconfig::migrate_shard_to_cpu(shard_id, new_cpu);
    }
    crate::timeseries::record_self_metrics(ts.saturating_mul(1000), &sample);
}
```

### 片段 3：`ingest_and_evaluate` — 慢副本保护主库与慢磁盘自动降级

**源码位置**：`src/autotune.rs:L903-L1005`（节选）

```rust
        // 灰故障 #1：慢副本外科手术式断连保护主库
        // 仅当主库内存压力 >= 85% 且最差副本输出缓冲 >= 70%（或积压 >= 16MiB 且 ACK 滞后 >= 5s）时计数；
        // 内存充裕时不会断开副本，只发告警。
        let threatens_master = sample.maxmemory_bytes > 0
            && sample.mem_pressure_permille >= 850
            && (worst.obuf_pct >= 70
                || (worst.obuf_bytes >= 16 * 1024 * 1024 && worst.ack_lag_secs >= 5));
        if threatens_master {
            st.slow_replica_protect_streak += 1;
            // 3 秒迟滞（Hysteresis）：连续 3 次采样命中才动作，过滤瞬时网络毛刺。
            if st.slow_replica_protect_streak >= 3 {
                let reason = format!(
                    "Master memory at {:.1}% and slow replica {} obuf={} bytes ({}%, ack_lag={}s); disconnecting only this replica to protect master",
                    sample.mem_pressure_permille as f64 / 10.0,
                    worst.peer, worst.obuf_bytes, worst.obuf_pct, worst.ack_lag_secs
                );
                // record_action 内置冷却检查，返回 true 表示不在冷却期内且已记入审计日志。
                if st.record_action(
                    sample.ts_unix, true, "slow-replica-disconnect",
                    worst.peer.clone(), "disconnected".to_string(), reason.clone(),
                ) {
                    crate::log_warning!("AUTOTUNE PROTECT-MASTER: {}", reason);
                    st.slow_replica_protect_streak = 0;
                    // 只返回待断开 ID，留到 drop(st) 之后再真正执行断连。
                    disconnect_slow_replica = Some(worst.id);
                }
            }
        } else {
            st.slow_replica_protect_streak = 0;
        }
    // ...
    // 灰故障 #2：应用层 AOF fsync (>=100ms) + 内核 IO PSI (>=20%) 双信号识别慢磁盘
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
            // 自动打开 no-appendfsync-on-rewrite，避免后台 AOF 重写刷盘把前台写延迟拖垮。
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

### 片段 4：`evaluate_cpu_steal` 与 `migrate_shard_to_cpu` — 吵闹邻居四重护栏与在线迁核

**源码位置**：`src/autotune.rs:L1410-L1485` & `src/autoconfig.rs:L713-L735`

```rust
    // 灰故障 #3：吵闹邻居（虚拟化 CPU Steal）四重护栏检测
    let mut migration: Option<(usize, usize, usize)> = None;
    for pin in shard_pins {
        let steal_pct = per_cpu_steal.get(&pin.current_cpu).copied().unwrap_or(0);
        if steal_pct >= 15 {
            let streak = {
                let s = st.steal_streak.entry(pin.shard_id).or_insert(0);
                *s += 1;
                *s
            };
            // 护栏 1：steal >= 15% 持续 5 秒发告警，>= 20% 才考虑迁核；单次 tick 最多迁 1 核。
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
                // 护栏 2：is_none_or 检查单 Shard 60 秒防乒乓冷却期。
                let cooled = st
                    .last_migrate_ts
                    .get(&pin.shard_id)
                    .is_none_or(|&last| ts.saturating_sub(last) >= MIGRATE_COOLDOWN_SECS);
                if cooled {
                    // 护栏 3 & 4：只从空闲物理核（spare_cpus）里挑选 steal <= 5% 且至少干净 10% 的核。
                    let best_spare = spare_cpus
                        .iter()
                        .copied()
                        .map(|cpu| (cpu, per_cpu_steal.get(&cpu).copied().unwrap_or(0)))
                        .filter(|&(_, s_steal)| s_steal <= 5 && steal_pct >= s_steal + 10)
                        .min_by_key(|&(_, s_steal)| s_steal);
                    if let Some((target_cpu, target_steal)) = best_spare {
                        // ... 记录审计动作、更新冷却时间戳与 streak ...
                        migration = Some((pin.shard_id, pin.current_cpu, target_cpu));
                    }
                }
            }
        } else {
            st.steal_streak.insert(pin.shard_id, 0);
        }
    }
    migration

// --- 锁外执行跨线程无侵入迁核（src/autoconfig.rs）---
        // 安全边界前置校验：进入 unsafe 调 C 宏 CPU_SET 前必须确保 target_cpu < CPU_SETSIZE，
        // 否则会越界写栈上的 cpu_set_t 位图导致未定义行为。
        if target_cpu >= libc::CPU_SETSIZE as usize {
            return false;
        }
        let ok = unsafe {
            // C 结构体 libc::cpu_set_t 未实现 Rust Default，需用 mem::zeroed() 零初始化。
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(target_cpu, &mut set);
            // 直接把目标 Shard 线程的内核 TID 挪到新物理核，无需停服或重建事件循环。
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

### 片段 5：`send_resp_command` 与 `redact_config_output` — 极简 RESP2 探测与脱敏

**源码位置**：`src/doctor.rs:L273-L341`

```rust
// 刻意不拉起 monoio 也不引入外部 Redis 客户端库，用标准库同步 TcpStream 手拼 RESP2 请求，
// 让 rudis doctor / support-bundle 在故障环境里秒级自包含运行。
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
                // 注意：此处以 `n < 4096` 猜消息结束在 TCP 分包场景下存在截断风险（见第三节审计）。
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
    // from_utf8_lossy 容忍二进制/非 UTF-8 响应字节，不会因编码异常 panic。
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
    // 逐行扫描 CONFIG GET * 输出：命中敏感配置键后，把下一行对应值替换为 <REDACTED>。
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

### 片段 6：`try_admit_new_connection_at` 与 `keys_matching_bounded` — 连接风暴无锁限流与 `KEYS` 扫描预算护栏

**源码位置**：`src/server.rs:L104-L149`

```rust
#[inline]
fn try_admit_new_connection_at(now_sec: u64, count_throttle: bool) -> bool {
    let limit = MAX_NEW_CONNS_PER_SEC.load(Ordering::Relaxed);
    if limit == 0 {
        return true;
    }
    let prev_sec = CONN_RATE_WINDOW_SEC.load(Ordering::Relaxed);
    // 跨秒时仅由胜出 CAS 的线程重置窗口计数为 1，其余并发 accept 继续累加。
    if now_sec != prev_sec
        && CONN_RATE_WINDOW_SEC
            .compare_exchange(prev_sec, now_sec, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
    {
        CONN_RATE_WINDOW_COUNT.store(1, Ordering::Relaxed);
        return true;
    }
    let count = CONN_RATE_WINDOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
    if count <= limit {
        true
    } else {
        // 1ms 退避后的重试调用会传 count_throttle = false，避免同一连接被重复计入限流次数。
        if count_throttle {
            CONN_STORM_THROTTLED_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
        false
    }
}
```

**源码位置**：`src/table/flat.rs:L1295-L1325`

```rust
    pub fn keys_matching_bounded(&self, pattern: &[u8], limit: usize) -> (Vec<Bytes>, bool) {
        let mut res = Vec::new();
        let mut scanned = 0usize;
        for seg in &self.segments {
            if Self::is_hole(seg) {
                continue;
            }
            for entry in seg.iter_entries() {
                if limit > 0 && scanned >= limit {
                    return (res, true);
                }
                scanned += 1;
                if !crate::asm::is_importing_key(&entry.key)
                    && crate::pubsub::glob_match(pattern, &entry.key)
                {
                    res.push(entry.key.to_bytes());
                }
            }
        }
        (res, false)
    }

    pub fn keys_matching(&self, pattern: &[u8]) -> Vec<Bytes> {
        let limit = crate::connection::max_keys_scan_limit();
        let (res, truncated) = self.keys_matching_bounded(pattern, limit);
        if truncated {
            crate::connection::KEYS_SCAN_GUARD_TRIPS
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        res
    }
```

### 片段 7：`check_fencing_lease` 与 `encode_wal_segment` — Fencing Epoch 防脑裂与 `RWL1` 组提交 WAL

**源码位置**：`src/serverless.rs:L2288-L2335`

```rust
pub fn check_fencing_lease(tenant: &TenantEntry) -> Result<(), String> {
    let (state, snap_dir) = {
        let cfg = tenant.config.read();
        (cfg.state, cfg.snapshot_dir.clone())
    };
    if state == TenantState::Fenced {
        tenant.meter.fenced_rejects.fetch_add(1, Ordering::Relaxed);
        return Err("FENCED_EPOCH tenant ownership moved to newer epoch".to_string());
    }
    let Some(base_dir) = snap_dir else {
        return Ok(());
    };
    let tdir = tenant_dir_path(&base_dir, tenant.id);
    if let Ok(Some(disk_lease)) = read_lease(&tdir) {
        let local_epoch = tenant.meter.epoch.load(Ordering::Acquire);
        if disk_lease.epoch > local_epoch {
            tenant.config.write().state = TenantState::Fenced;
            tenant.meter.fenced_rejects.fetch_add(1, Ordering::Relaxed);
            return Err("FENCED_EPOCH tenant ownership moved to newer epoch".to_string());
        }
    }
    Ok(())
}
```

**源码位置**：`src/serverless.rs:L2129-L2166`

```rust
pub fn encode_wal_segment(epoch: u64, records: &[WalRecord]) -> Vec<u8> {
    let first_seq = records.first().map_or(0, |r| r.seq);
    let mut payload = Vec::with_capacity(20 + records.len() * 48);
    payload.extend_from_slice(&epoch.to_le_bytes());
    payload.extend_from_slice(&first_seq.to_le_bytes());
    payload.extend_from_slice(&(records.len() as u32).to_le_bytes());
    for rec in records {
        payload.extend_from_slice(&rec.seq.to_le_bytes());
        payload.extend_from_slice(&rec.timestamp_ms.to_le_bytes());
        payload.extend_from_slice(&(rec.cmd_args.len() as u32).to_le_bytes());
        for arg in &rec.cmd_args {
            payload.extend_from_slice(&(arg.len() as u32).to_le_bytes());
            payload.extend_from_slice(arg);
        }
    }

    let mut crc = Crc::new();
    crc.update(&payload);
    let checksum = crc.sum();

    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(WAL_MAGIC);
    frame.extend_from_slice(&checksum.to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}
```

### 片段 8：`migrate_tenant_async` 与 `stream_big_key_chunked` — Phase 4 在线零停机租户迁移与大集合分块流式传输

Phase 4 的 `TENANT.MIGRATE <slug> TO <host>:<port> [CHUNK_SIZE <n>]` 把跨节点租户迁移拆成三阶段：先开启 `migration_delta` 捕获并发写入，再用 64 KiB `RESTORE` 批次流水线迁移普通键，对超过 `CHUNK_SIZE` 的大型 Hash/List/Set/ZSet 走 `stream_big_key_chunked`（基于 `HSCAN` / `LRANGE` / `SSCAN` / `ZSCAN` 非阻塞分块推送），最后循环追平增量并完成原子切换（实测 100 Strings + 600 字段 Hash + 500 元素 List 总耗时 **43.4 ms**，原子切换停顿仅 **1.46 ms**；旧节点对后续 HTTP 请求返回 `307 Temporary Redirect` 与 `X-Rudis-Owner` 响应头）。

**源码位置**：`src/serverless.rs:L3012-L3055`

```rust
async fn migrate_tenant_async(
    base_port: u16,
    tenant: &Arc<TenantEntry>,
    target_addr: &str,
    custom_dir: Option<&Path>,
    chunk_size: usize,
) -> Result<Value, String> {
    let t0 = Instant::now();
    let target_port = parse_target_port(target_addr)?;

    // 0. Validate fencing & active state; drain any cold stubs before migrating.
    check_fencing_lease(tenant)?;
    if tenant.hydrating_remaining() > 0 {
        hydrate_all_remaining_blocks(base_port, tenant).await?;
    }
    let slug = {
        let cfg = tenant.config.read();
        if cfg.state != TenantState::Active {
            return Err(format!(
                "cannot migrate tenant '{}' in state {}",
                cfg.slug,
                cfg.state.as_str()
            ));
        }
        cfg.slug.clone()
    };

    // Start recording concurrent writes into `migration_delta` BEFORE Phase 1 SCAN begins.
    *tenant.migration_delta.lock() = Some(Vec::new());

    let mig_res: Result<Value, String> = async {
        let src_addr = format!("127.0.0.1:{}", base_port);
        let mut src_conn = RemoteRespConn::connect(&src_addr).await?;
        let mut dst_conn = RemoteRespConn::connect(target_addr).await?;

        // ====================================================================
        // Phase 1: Non-Blocking Chunked Snapshot Streaming
        // ====================================================================
        let glob_pat = encode_tenant_glob_pattern(tenant.id, b"*");
        let scan_count_bytes = MIGRATE_SCAN_COUNT.to_string().into_bytes();
        let mut scan_cursor = b"0".to_vec();
        let mut seen_keys: HashSet<Vec<u8>> = HashSet::new();
        let mut keys_migrated: u64 = 0;
        let mut big_keys_migrated: u64 = 0;
```

**源码位置**：`src/serverless.rs:L2680-L2712`

```rust
async fn stream_big_key_chunked(
    src_conn: &mut RemoteRespConn,
    dst_conn: &mut RemoteRespConn,
    raw_key: &[u8],
    key_type: &str,
    cardinality: usize,
    pttl_ms: i64,
    chunk_size: usize,
) -> Result<u64, String> {
    // Ensure a clean destination key before streaming chunks (critical for RPUSH on lists).
    let mut del_wire = Vec::with_capacity(raw_key.len() + 32);
    encode_resp_array(&[b"DEL".to_vec(), raw_key.to_vec()], &mut del_wire);
    let _ = dst_conn.pipeline(del_wire, 1).await?;

    let mut chunks_streamed: u64 = 0;

    match key_type {
        "hash" => {
            let mut cursor = b"0".to_vec();
            let count_bytes = chunk_size.to_string().into_bytes();
            loop {
                let mut wire = Vec::with_capacity(raw_key.len() + 64);
                encode_resp_array(
                    &[
                        b"HSCAN".to_vec(),
                        raw_key.to_vec(),
                        cursor,
                        b"COUNT".to_vec(),
                        count_bytes.clone(),
                    ],
                    &mut wire,
                );
                let mut replies = src_conn.pipeline(wire, 1).await?;
```

---

## 三、动手验证

```bash
# 1. 运行硬件自配置模块全部单测
cargo test --lib autoconfig::tests

# 2. 运行 Auto-Tune 与灰故障自愈模块全部单测
cargo test --lib autotune::tests

# 3. 运行 doctor 与 support-bundle 模块全部单测
cargo test --lib doctor::tests

# 4. 单独运行本章重点剖析的核心测试
cargo test --lib autoconfig::tests::test_auto_configure_dedups_smt_reserves_irq_and_sets_maxmemory
cargo test --lib autoconfig::tests::test_numa_local_pinning_when_threads_fit_in_one_node
cargo test --lib autotune::tests::test_slow_replica_alert_and_master_protection
cargo test --lib autotune::tests::test_noisy_neighbor_steal_alert_and_core_avoidance
cargo test --lib autotune::tests::test_slow_disk_io_alert_and_auto_degradation
cargo test --lib doctor::tests::test_redact_config_output

# 5. 运行 Ops MCP 7 工具、Streamable HTTP POST /mcp 与连接/扫描护栏测试
cargo test --lib mcp::tests
cargo test --test e2e_ops_mcp
cargo test --lib test_flat_table_keys_matching_budget_guard

# 6. 运行 Serverless 模式（Phase 1-4 多租户/Scale-to-Zero/WAL/Failover/在线迁移）单测与端到端测试
cargo test --lib serverless::
cargo test --test e2e_serverless
```

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **高危待修** | `src/autotune.rs:L669-L699`, `L707-L738`, `L999-L1065` | 三类灰故障自愈均未检查 `mode`，在全局默认的只读 `Observe` 与 `Suggest` 模式下也会无条件踢副本、改 `no-appendfsync-on-rewrite` 或在线迁核，违背只读契约 |
| **高危待修** | `src/doctor.rs:L286-L306` | `send_resp_command` 用 `if n < 4096 { break; }` 猜包边界，TCP 分包时会静默截断 `INFO ALL`/`CONFIG GET *`，恰好 4096 整数倍时会卡满 2 秒超时；且缺少 `AUTH`/TLS 支持 |
| **高危待修** | `src/doctor.rs:L199-L203`, `L310-L337` | `support-bundle` 未对 `SLOWLOG GET 20` 里的 `AUTH`/`CONFIG SET` 凭据脱敏；`redact_config_output` 遇到 RESP 空串 `$-1` 会错位把下一个配置键名替换成 `<REDACTED>` |
| **中危待修** | `src/autoconfig.rs:L126-L173` | cgroup 配额硬编码只读 `/sys/fs/cgroup/{memory.max,cpu.max}` 根路径，systemd 切片或 `cgroupns=host` 下会漏检子路径限制导致按整机内存算 `maxmemory` |
| **中危待修** | `src/autotune.rs:L720-L737`, `L752-L886`, `L529-L551` | 除 `cross-shard-spin` 外其余调优项与 `no-appendfsync-on-rewrite` 均为单向开关无恢复回滚；`string-compression` 的 `>= 80%` 条件复用 `>= 85%` 的 `high_mem_streak`，导致 80%–84.9% 区间不可达 |
| **中危待修** | `src/autotune.rs:L411-L416`, `L1033-L1056`, `L1181-L1188` | 踢副本/迁核先记 `APPLIED` 再执行且 `let _ =` 忽略失败返回值；迁核未优先同 NUMA 节点；`AUTOTUNE STATUS`/`REPORT` 读取启动期不可变 `STARTUP_PLAN`，迁核后仍显示旧核号 |
| **低危待清理** | `src/autoconfig.rs:L270-L283`, `L601-L605`, `src/autotune.rs:L302-L307` | 部分 ARM64/虚拟化 `physical_package_id=-1` 回退为 `0` 可能误合并物理核；`apply_numa_local_mempolicy` 在 32 位 Linux 不可编译；冷却计时用墙钟 `SystemTime` 遇 NTP 回拨会静默屏蔽告警 |
| **低危待清理** | `src/doctor.rs:L13-L36`, `L133`, `L261-L264`, `src/autotune.rs:L66` | `doctor` 有告警仍返回退出码 0 且吞掉未知参数；`AUTOTUNE_MODE`/`STATE` 未按 `base_port` 隔离；`autoconfig.rs` 与 `doctor.rs` 重复封装 `getrlimit(RLIMIT_NOFILE)` |

> **安全性核查备注**：三个文件的非测试代码中实现了 **0 处 `.unwrap()` / `.expect()`**；`src/autotune.rs` 为 100% Safe Rust，其余 5 处 `unsafe`（`getrlimit`/`setrlimit`、`SYS_gettid`、`SYS_set_mempolicy`、`sched_setaffinity`）在 64 位 Linux 下均满足安全前置边界。
