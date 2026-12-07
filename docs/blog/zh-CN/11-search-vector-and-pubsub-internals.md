> **语言：** [English](../11-search-vector-and-pubsub-internals.md) | **中文**

# 第 11 篇：Search 向量检索引擎、Thread-per-Core Pub/Sub 与自动驾驶式 Auto-Tune

*《Rudis 内部原理解析》第 11 篇（[目录](README.md)）。*

前 10 篇拆解了 Rudis 的核心底座：`io_uring`、40 字节 `RudisFlatTable`、无 `fork()` 快照、集群热扩缩容、NVMe 分层与分段事务锁。而在真实生产环境里，还有三大高频子系统——它们在单线程 Redis/Valkey、Dragonfly 与 Thread-per-Core Rust 引擎之间的架构分叉同样巨大：

1. **全文检索与混合向量搜索（`FT.*` / HNSW / 乘积量化 PQ / 语义缓存）**（`src/search.rs`、`src/vector.rs`）
2. **Thread-per-Core Pub/Sub 与 Redis 7 分片消息（`PUBLISH` / `PSUBSCRIBE` / `SPUBLISH`）**（`src/pubsub.rs`、`src/router.rs`）
3. **自动驾驶式运维底座（硬件感知 Auto-Configure、`AUTOTUNE`、`TS.*` 自监控时序库与零开销 `AUTOTUNE DIAGNOSE`）**（`src/autoconfig.rs`、`src/autotune.rs`、`src/timeseries.rs`）

下面我们把每个子系统的内部实现、与 Redis/Valkey/Dragonfly 的设计差异，以及背后明确的性能与内存取舍全部摊开讲透。

---

## 1. 全文检索与向量引擎（`src/search.rs`、`src/vector.rs`）

### Rudis vs. RediSearch vs. Dragonfly Search 的设计差异

| 设计维度 | RediSearch（C 模块） | Dragonfly Search | Rudis（`src/search.rs` + `src/vector.rs`） |
|---|---|---|---|
| **集成方式** | 外部 C 动态模块（`RM_*` API + 全局锁） | 原生 C++ 分片索引 | **原生 Rust** 直接编译进引擎，零 FFI / 模块边界开销 |
| **索引分区** | 单一全局倒排 + HNSW 索引（需互斥锁保护） | Shard 本地倒排 + HNSW，查询扇出合并 | **Shard 本地** 倒排 + HNSW / Flat / PQ 索引，多核并行扇出 + Top-K 归并 |
| **向量精度类型** | `FLOAT32`、`FLOAT64`、`FLOAT16`、`BFLOAT16` | `FLOAT32` | **`FLOAT32`、`FLOAT64`、`FLOAT16`、`BFLOAT16`、`INT8`、`UINT8`** |
| **向量内存压缩** | 原始浮点向量（内存极贵） | 原始浮点向量 | 内置 **标量量化（`INT8`）+ 乘积量化（`PQVector`，内存省 8×–32×）** |
| **大模型语义缓存** | 需业务层 / LangChain 外部拼接 | 外部实现 | **原生一等公民 `SEMANTIC.*` 命令族**（内置 TTL 与 Scope 隔离） |

### 一次混合 `FT.SEARCH` 是如何并行执行的

当写入匹配某个索引 `PREFIX` 的 key（`HSET` 或 `JSON.SET`）时，**归属该 key 的 shard 在本核原地更新**本地倒排索引（支持 BM25 词频打分的 `Text`、有序区间 `Numeric`、标签集合 `Tag`）和本地向量索引（`HnswIndex` / `FlatIndex` / `ProductQuantizer`），**零跨核加锁**：

```text
FT.SEARCH idx "(@region:{us-west} @price:[10 50])=>[KNN 10 @vec $BLOB]"
   │
   ├──► Shard 0：本核过滤 Tag/Numeric -> 本核 HNSW 找 Top-10
   ├──► Shard 1：本核过滤 Tag/Numeric -> 本核 HNSW 找 Top-10
   │      ...（全部 N 个物理核并行执行）
   └──► Shard N-1：本核过滤 Tag/Numeric -> 本核 HNSW 找 Top-10
           │
           ▼
   协调核归并 N × 10 候选集 -> 输出精确全局 Top-10
```

### 关键取舍（Trade-offs）

- **为什么选「Shard 本地索引 + 扇出归并」，而不是维护一张全局 HNSW 图？**
  - **收益**：索引写入吞吐随物理核数线性扩展（零全局写锁），而且每次 `FT.SEARCH` 天然利用全部物理核并行扫图，大数据集查询延迟大幅下降。
  - **代价**：为保证全局 Top-K 精确召回，每个 shard 都要返回本地 Top-K（而不是 $K/N$），因此在极小数据集（`< 1,000` 文档）上会多付出约 15–30 µs 的跨核扇出开销。
- **为什么内置乘积量化（`ProductQuantizer` + k-means 码本）？**
  - 一条 1,536 维 `FLOAT32` 向量裸存要 **6,144 字节**，1,000 万条就是 **61.4 GiB**。切成子向量并量化到 8-bit 聚类中心（`PQVector`）后，向量内存直接压低 **8×–32×**，查询期用非对称距离查表（ADC）保持 >90% 召回率，让单机轻松扛下千万级向量检索。

---

## 2. Thread-per-Core Pub/Sub（`src/pubsub.rs`、`src/router.rs`）

### 核心难题

在单线程 Redis/Valkey 里，`PUBLISH` 只需查一张全局哈希表 `pubsub_channels` 并把帧写进同线程的所有订阅者 socket。

但在 **Shared-Nothing Thread-per-Core** 架构里，发布者可能落在 Shard 0，订阅者却挂在 Shard 3 和 Shard 7。两种直觉方案都会踩坑：
1. **每次 `PUBLISH` 无脑广播全部 shard**：哪怕只有 1 个 shard 有订阅者也要唤醒全部 $N$ 个核，核数越多越慢；
2. **用一把全局 `RwLock<HashMap>` 管订阅表**：每次订阅/取消/发布都在跨核抢缓存行，彻底破坏无锁架构。

### Rudis 的解法：分段无锁存在位图（Striped Presence Bitmask）+ Shard 本地订阅表

每个 shard 的订阅表（`PubSubHub.channels` / `.patterns` / `.shard_channels`）保持 **100% 线程本地 `RefCell`（零锁）**。同时维护一张极小的**分段原子存在位图**，让发布者用 1 次原子读精准跳过没有任何订阅者的 shard：

```text
PUBLISH "orders:us" payload   （到达 Shard 0）
   │
   ├── 1. 哈希频道名 -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. 读 1 个原子 u64：mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      假设 mask = 0b0000_1000_0001（只有 Shard 0 和 Shard 7 有订阅者！）
   ├── 3. 在 Shard 0 本地投递（Bytes 引用计数零拷贝）
   └── 4. 仅向 Shard 7 发一条 SPSC mailbox 消息！
          （Shard 1, 2, 3, 4, 5, 6 完全不被唤醒！）
```

而对于 **Redis 7 分片消息（`SPUBLISH` / `SSUBSCRIBE`）**：
- 频道直接绑定到唯一哈希槽（`CRC16(channel) % 16384`）→ **点对点直达单个归属 shard**，连位图都不扫、零扇出、且与 `PSUBSCRIBE` 模式匹配完全隔离。

### 关键取舍（Trade-offs）

- **允许极少误报，绝不漏发、绝不加锁**：因为存在位图按哈希分段，两个无关频道偶发撞在同一分段时，最多多唤醒 1 个空跑的 shard 检查一下，**绝对不会丢消息**（0 漏报）。
- **通配符订阅（`PSUBSCRIBE`）**：通配符无法按精确频道名哈希，因此用独立的单字 `PATTERN_PRESENCE` 按 shard 标记“该核是否存在模式订阅者”——只要某核没有 `PSUBSCRIBE` 客户端，依然 1 次原子读直接跳过。

---

## 3. 自动驾驶式运维：Auto-Configure、`AUTOTUNE`、`TS.*` 与零开销 `AUTOTUNE DIAGNOSE`

传统 Redis/Valkey 启动时默认 `maxmemory 0`、不做物理核/SMT/NUMA/网卡中断感知、也不带内置时序自监控；上线前运维必须手工算核、避开超线程、给网卡留中断核、调 `somaxconn`/`RLIMIT_NOFILE`，排障还得额外搭一套 Prometheus + Grafana。

Rudis 直接把「自我配置 + 自我监控 + 自我调优 + 自我诊断」做进了引擎本身：

| 能力 | 模块 | 自动完成的工作 |
|---|---|---|
| **硬件感知 Auto-Configure**（默认开启） | `src/autoconfig.rs` | 自动探测物理核 vs. SMT 超线程、NUMA 节点、`/proc/interrupts` 中断最忙的核、`sched_getaffinity` 与 cgroup v1/v2 CPU/内存上限。严格绑定独立物理核、优先单 NUMA 节点紧凑排布、自动把中断最忙的物理核让给 OS/网卡；每 shard 自动启用 Linux `MPOL_PREFERRED` 本地 NUMA 内存分配、监听 socket 自动设 `SO_INCOMING_CPU` + `somaxconn` backlog + 提升 `RLIMIT_NOFILE`；若用户传入明显不合理的 `--threads`/`--maxmemory`，打 `WARNING` 日志并自动覆写为安全最优值。 |
| **内置 `TS.*` 自监控时序库** | `src/timeseries.rs` | 每秒自动把 10 项核心指标（`rudis:metrics:ops_per_sec`、`mem_pressure_pct`、`evicted_per_sec`、`hit_ratio_pct`、`connected_clients`、`slowlog_delta` 等）写入标准 RedisTimeSeries 序列，既可直接用 `TS.QUERYINDEX source=rudis` / `TS.MRANGE` 自查，也可直接对接 Grafana Redis 插件或 Prometheus `/metrics`。 |
| **闭环 Auto-Tuning** | `src/autotune.rs` | 支持 `off \| observe \| suggest \| auto` 四档安全模式，内置防抖 + 30s 冷却 + 审计历史（`AUTOTUNE HISTORY`）。提供 6 类同步写 `WARNING` 日志的异常告警，以及 5 条闭环调优规则（`hot-key-cache`、`hot-slot-rebalance`、`cross-shard-spin`、80% 内存压力自动开启自适应 LZF `string-compression`、88% 内存压力温和下调 NVMe `tiered-offload-threshold`）。 |
| **零热路径开销慢查询自诊断** | `src/slowlog.rs` + `src/autotune.rs` | 仅在耗时跨过 `slowlog-log-slower-than` 的极少数慢路径触发（**正常快路径 0 ns 额外开销**），自动归因 7 类根因（`O_N_FULL_SCAN`、`LARGE_BATCH_OR_PAYLOAD`、`LUA_SCRIPT_EXECUTION`、`MULTI_KEY_CROSS_SHARD`、`MEMORY_PRESSURE_EVICTION`、`HIGH_CONCURRENCY_CONTENTION`、`EVENT_LOOP_OR_OS_STALL`）并给出优化建议，通过 `AUTOTUNE DIAGNOSE` 和结构化 `AUTOTUNE REPORT` JSON 输出。 |

`AUTOTUNE REPORT` 输出的结构化 JSON 同时囊括硬件拓扑、60 秒指标窗口、异常告警、调优审计与慢查询根因汇总——既能直接给运维/仪表盘消费，也为后续接入本地小模型（SLM）做一键智能诊断做好了标准接口。

### Release 实测数据（自适应 LZF 压缩与 Valkey 在线迁移）

- **自适应 LZF 大字符串压缩（`100,000 × ~1 KiB` 真实 JSON，4 线程，release 构建）：**

| 模式 | `used_memory` | 进程 RSS | `SET 100K` | `GET 10K` |
|---|---:|---:|---:|---:|
| `string-compression no`（默认） | 105.97 MiB | 134.32 MiB | 0.721 s | 46.2 ms |
| `string-compression yes`（或内存 `>=80%` 自动开启） | **20.34 MiB（−80.8%）** | **47.77 MiB（−64.4%）** | 0.810 s | **49.9 ms** |

- **Valkey 在线零停机迁移（`201,208` keys / `132.58 MB`，8 线程，release 构建，流式增量 RDB，`scripts/test_valkey_migration.py`）：**
  - **Valkey → Rudis**：全量同步 **`0.201 s`（658.9 MB/s，对比 Dragonfly 为 1.06×）**，切主 **`0.39 ms`**（对比 Dragonfly `29.20 ms`），并发在线写 **0 丢失**，反向复制回滚通过。
  - **Valkey → Dragonfly**：全量同步 `0.214 s`（`620.7 MB/s`），切主 `29.20 ms`，并发在线写 0 丢失。
  - 放大到 **501,344 keys / 332.91 MB**：Rudis `0.536 s`（`620.6 MB/s`）、切主 **`0.23 ms`** vs. Dragonfly **`0.528 s`（`630.9 MB/s`）**、切主 `20.53 ms`（该规模下 Dragonfly 全量加载略快约 1.5%，Rudis 切主停顿更短）。

### 优缺点取舍与本地复现

- **需要注意的取舍**：开启 `string-compression yes` 会对可压缩字符串的 `SET`/`GET` 带来约 8%–12% 的 CPU 开销（内存紧张时收益显著，内存充裕时默认关闭即可）；Search/HNSW 属于扩展引擎，追求纯 Redis 接口时可通过关闭 `--enable-experimental-commands` 隐藏。
- **一键本地复现命令**：
  ```bash
  cargo build --release
  # Search / HNSW / BM25 基准（完整记录：docs/benchmarks/search_hnsw.md）
  python3 scripts/benchmark_search_hnsw.py
  # Pub/Sub 与 Sharded Pub/Sub 扇出基准
  python3 scripts/benchmark_pubsub.py
  # Valkey -> Rudis 零停机在线迁移与 Dragonfly 对比（docs/migration-from-redis.md）
  python3 scripts/test_valkey_migration.py \
    --rudis-bin target/release/rudis \
    --valkey-bin /path/to/valkey-server \
    --dragonfly-bin /path/to/dragonfly
  ```
