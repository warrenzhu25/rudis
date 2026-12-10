# Rudis 内部原理 — 完整单页合集版（00–13 共 14 篇）

> 本文自动合并自最新精修版 14 篇单主题博客（`00-why-we-built-rudis.md` 至 `13-contributing-guide-and-codebase-map.md`），适合单页通读或导出阅读。

---

## 目录 / Table of Contents

- 为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库：Rudis 的初心、架构权衡与实测
- 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh
- 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚
- 第 3 篇：集合数据结构、位压缩小字符串与原生扩展
- 第 4 篇：无 `fork()` 持久化、双通道复制与零停机迁移
- 第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容
- 第 6 篇：驯服数据倾斜、1.19M tx/s 分片事务与每核无锁 Lua 沙箱
- 第 7 篇：超越内存 — Per-Shard NVMe 分层存储与 AI KV-Cache 卸载
- 第 8 篇：全文检索、HNSW 向量图、向量量化与 `perf` 性能攻坚
- 第 9 篇：消息与流处理 — Thread-per-Core Pub/Sub、Streams 与原生 Kafka `9092`（分块 NVMe/S3 分层）
- 第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈
- 第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验
- 第 12 篇：测试、混沌工程与工程纪律
- 第 13 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

---

## 为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库：Rudis 的初心、架构权衡与实测

*一篇读懂 Rudis：从我对 Redis / Valkey 的 6 个真实痛点出发，讲清楚为什么用 AI 写底层系统反而应该选 Rust、我们是怎么一步步把多核、无 `fork()`、免 Sentinel、Self-Healing 自愈和混沌工程做出来的、中间做过哪些关键设计权衡，以及哪些场景我们依然不如竞品。*

---

### 一、初心：为什么还要造一个 Redis 替代品？

用和学 Redis / Valkey 这么多年，有 6 个痛点一直让我觉得“不太对劲”：

1. **都什么年代了，核心执行还在单线程？**
   现在随便一台云主机都是 16 / 32 / 64 核，传统 Redis / Valkey 即便开了多线程 I/O，真正执行命令的依然是单线程——写密集场景下，大量物理核干坐着，太不符合常理。
2. **不喜欢 `fork()` 做 RDB 快照带来的内存预留税**
   每次 `BGSAVE`（后台生成 RDB 全量内存快照）都依赖操作系统 `fork()`（复制整个进程地址空间），写时复制（CoW，主进程改数据时内核被迫整页复制内存）逼着你必须预留大量冗余内存，大内存实例还容易抖动。
3. **集群扩缩容太慢、太不可控**
   老式逐 Key `MIGRATE`（把键一个个序列化发往新节点）在大集群扩缩容时既慢又难控制，迁移过程很难预测。
4. **为了高可用还要再单独养一套 Sentinel 集群，太浪费**
   传统 Redis 需要额外维护一套 Sentinel（哨兵）监控集群来做主从探活和故障切换。节点自己检测自己不就好了吗？专门再养一套哨兵既浪费机器，又多一层运维故障面。
5. **云上 VM 并不独占物理机，灰故障太难防**
   现在生产几乎都在云上，VM 共享底层物理机：邻居 VM 抢占单个物理核（CPU Steal，虚拟机被迫等待物理核的时间占比）、个别慢从节点撑爆网络发送缓冲区、云盘 `fsync`（强制把缓存刷入磁盘）偶发卡顿，进程没挂但尾延迟已经炸了。
6. **都 AI 年代了，为什么运维还要靠人半夜翻文章手动调参？**
   学 Redis 时到处都是教你怎么调 `maxmemory`、调 `client-output-buffer-limit`、翻 `SLOWLOG` 查慢查询、排查 Hot Key / Hot Slot 的文章。我觉得数据库完全应该基于简单清晰的规则，做到 **Self-Healing（自诊断、自适应、自修复）**，把人工干预降到最低。

除此之外，我还想做一次真实的工程实验：**市面上现在有这么多 AI Coding Agent 和大模型，如果人只负责提 Idea、做架构与设计判断、守住质量红线，把大量编码交给 AI，到底能不能做出一个接近生产可用的底层数据库？**

---

### 二、为什么用 AI Coding Agent 写数据库，选 Rust 反而比 C/C++ 顺手？

很多人听说选 Rust 会下意识觉得“所有权、生命周期太难学、编译器太难伺候”。但实际用 AI Agent 写下来，我发现一个很有意思的反常识结论：

- **用 AI 写 C / C++ 其实非常累**：满屏裸指针、手写长度与边界判断，编译器管得太松；AI 生成的代码往往能编过，但跑着跑着就突然 crash、segment fault、use-after-free，定位这种偶发内存破坏极耗精力。
- **用 AI 写 Rust 反而极其顺手**：Rust 严苛的编译器和所有权模型，对 AI 来说是一道天然的**静态护栏**——只要代码过了编译器，再叠加严苛的自动化测试（89 套官方 TCL + 混沌测试 + Fuzzing），后续极少出现莫名其妙的内存崩溃。

换句话说：**人负责想清楚架构取舍与不变量，Rust 编译器帮 AI 守住内存与并发安全底线，自动化测试套帮 AI 守住语义与性能底线**。Rudis 就是这样一步步迭代出来的。

---

### 三、六个痛点，我们具体怎么解、做了哪些权衡、效果如何？

<p align="center">
  <img src="../../assets/rudis-architecture.png" alt="Rudis Thread-per-Core 架构图" width="100%">
</p>

#### 1. 多核利用：Thread-per-Core + `io_uring`，用编译器锁死无锁隔离

- **怎么做**：采用严格 Thread-per-Core（每核独占单线程分片）的 `Monoio`（基于 Linux `io_uring` 异步共享环形队列的 Rust 运行时）。每个 CPU 核心独占一个数据分片（核心是 Rudis 自研的单分片平铺哈希表 `RudisFlatTable` + 40 字节紧凑条目）和独立事件循环，请求路径无全局锁；跨核请求通过无锁点对点 SPSC 环形队列（单写者单读者环形缓冲区）路由，跨核 `MGET`/`MSET` 用乐观 Seqlock（顺序锁，写前写后递增版本号，读端核对版本号未变即免锁确认快照一致）保证快照一致且线性扩展。
- **关键设计权衡**：
  - 在 Rust 里，跨线程共享通常用 `Arc<Mutex<T>>`（每次访问要跑 CPU 跨核原子指令 + 加锁，高并发下缓存行跨核弹跳几十纳秒）；Rudis 因为每核独占数据，直接用单线程专用的 `Rc<RefCell<T>>`（普通整数 `+1/-1`、约 1 ns 留在 L1 缓存），且编译器直接禁止跨核误访问。
  - **代价**：多核下如果业务把多个 Key 放在不同分片里执行 Lua 脚本，需要通过无锁车队 VLL 键级条带锁（Very Lightweight Locking，按固定顺序加轻量锁避免死锁）或 `{hash_tag}`（花括号哈希标签，强制把多个键路由到同一分片）协调；而且在核数较少（8 核）且无 pipeline（流水线，把多条命令打包在一次网络往返中发送）时，跨核跳转会让单请求略慢于单主线程的 Valkey。
- **实测效果**（32 物理核 Linux 虚拟机，服务端 16 核 vs 压测 16 核，1 KiB Value，`scripts/benchmark_multicore_suite.py`）：

| 负载（16 核，1 KiB Value） | Rudis (ops/s) | Dragonfly v2.1 (ops/s) | Valkey 9.2 (ops/s) | vs. Dragonfly | vs. Valkey |
|---|---:|---:|---:|---:|---:|
| `SET`（pipeline 16） | **2.61M** | 2.38M | 563K | 1.10× | **4.64×** |
| `GET`（pipeline 16） | **2.39M** | 1.63M | 1.32M | 1.47× | **1.82×** |
| 10 键随机 `MGET`（pipeline 8） | **1.02M** | 424K | 353K | **2.41×** | **2.89×** |
| 10 键随机 `DEL`（pipeline 8） | **851K** | 403K | 652K | **2.11×** | 1.31× |

  - **客观短板**：8 核无 pipeline 的 `SET` 和 10 键 `DEL` 上 Valkey 9.2 表现更优；32 B 不可压缩小值单键 RSS（进程实际占用的物理内存）为 `94.1 B/key`，比 Valkey（`89.0 B/key`）多约 5 B、比 Dragonfly（`87.0 B/key`）多约 7 B（但在 1 KiB 值上 Rudis 为 `1.14K B/key`，比 Valkey 的 `1.35K B/key` 省 **15.2%**）。
- **深度阅读**：[第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md) | [第 2 篇：存储引擎与每字节内存攻坚](02-storage-engine-and-memory.md) | [第 3 篇：集合数据结构、位压缩小字符串与原生扩展](03-collection-data-structures-and-memory-packing.md)

---

#### 2. 消灭 `fork()` 内存税：无 `fork()` 快照 + 零落盘流式增量 RDB

- **怎么做**：
  - **持久化**：各分片基于 `RudisFlatTable` 分段级协作式快照生成一致性 RDB，全程零 `fork()`、零 CoW 内存翻倍风险；
  - **在线迁移（外部 Redis / Valkey → Rudis）**：通过自研流式 RDB 分流器（`StreamingRdbDemuxer`），主库一边发 TCP RDB 流，Shard 0 一边零解压增量计算 CRC64（64 位完整性校验和）并按 Key 实时切片发给各目标核并行做 LZF（轻量级快速压缩算法）向量化解压入库，**全程不落临时盘**；还支持 `CONFIG SET rdb-skip-unsupported-modules yes` 跳过 Redis Stack 模块键不中断迁移；
  - **内部高速复制（Rudis ↔ Rudis）**：支持原生每分片并行复制流 `DFLY FLOW`（Dragonfly 提出的多流协议），每个核直接建独立 TCP 流直载，避免单流瓶颈。
- **关键设计权衡**：
  - `DFLY FLOW` 并行多流仅在 Rudis 之间生效，对接 Redis/Valkey 时自动回落标准 `PSYNC2`（Redis 标准主从增量复制协议）+ 流式增量 RDB；
  - 早期我们尝试过纯内存 `Vec<u8>` 无盘缓存，反而比落盘 `mmap`（内存映射文件）慢 35%，最终改用 Linux `memfd_create`（匿名内存文件接口）与流式直载才彻底翻盘。
- **实测效果**（`scripts/test_valkey_migration.py`）：
  - Valkey → Rudis 在线迁移（`201K` keys / `133 MB`，8 线程）：**0.201 s（659 MB/s）**，`REPLICAOF NO ONE` 提升耗时 **0.39 ms**（Dragonfly 为 `0.214 s` / `29.2 ms`），支持反向复制回滚。注意提升耗时不等于业务停顿：业务实际切换多久，取决于客户端或代理多快切到新地址；
  - 放大到 `501K` keys / `333 MB`：Dragonfly 纯批量导入略快 ~1.5%（`0.528 s` vs Rudis `0.536 s`），Rudis 的 `REPLICAOF NO ONE` 提升耗时更短（`0.23 ms` vs `20.5 ms`）；
  - Rudis → Rudis 原生 8 核并行 `DFLY FLOW`（`1M × 512 B` / `544 MiB`）：**0.690 s（790 MiB/s）**。
- **深度阅读**：[第 4 篇：无 `fork()` 持久化、并行复制与零停机在线迁移](04-persistence-replication-and-zero-downtime-migration.md) | [零停机迁移手册](../../migration-from-redis.md)

---

#### 3. 可控在线扩缩容 + 免 Sentinel 内建高可用

- **怎么做**：
  - **在线扩缩容**：实现步进式写时复制的**原子槽迁移（ASM，`CLUSTER MIGRATION`）**，源节点始终把在途快照控制在 64 MiB 以内，不阻塞正常读写；
  - **免 Sentinel 高可用**：开启 `cluster-replica-votes yes` 后，1 主 2 从（1M+2R）节点内置 gossip（去中心化点对点状态同步）心跳与投票选主，同时对外暴露标准 **Sentinel 发现 API**（`SENTINEL GET-MASTER-ADDR-BY-NAME` / `+switch-master`）与 `/readyz/master` K8s 探针，现有客户端和云原生负载均衡零改动直连。
- **关键设计权衡**：
  - 省掉独立 Sentinel 集群的前提是至少 3 节点形成多数派（1M+2R）；单主单从 2 节点无法自动防脑裂，这一点与所有共识/投票系统一致。
- **实测效果**：
  - 1M+2R 故障切换平均写就绪 RTO（故障恢复时间）**3.42 s**，0 丢 `WAIT 1`（至少 1 个从节点确认落入内存）确认写；
  - 3M→4M 在线扩缩容 **0.237 s（103 MB/s）**，4 核节点达 **0.166 s（153 MB/s）**。
- **深度阅读**：[第 5 篇：免 Sentinel 高可用与 250 ms 在线集群扩缩容](05-cluster-ha-and-live-autoscaling.md)

---

#### 4. AI 时代的 Self-Healing：热点自适应、免手动调参与云上灰故障自愈

这是我最看重的一块——尽量不引入新配置开关，用简单、防误伤、尽量不碰命令热路径的规则让数据库**自己诊断、自己保护**：

- **热点倾斜自适应（Hot Key & Hot Slot）**：
  - **Hot Slot 两层自动治理**：单槽打满单核（≥ `50K ops/s`）时在节点内部将其标记为子分片热点槽（`SUBSHARDED_SLOT`），按完整 Key 哈希把同槽里的无辜普通 Key 自动打散到本机其他核（跨节点依然严格遵守 Redis Cluster 的 CRC16 槽位映射，客户端零感知）；同时后台可把繁忙核上的其他普通槽平滑挪往空闲核，邻居 p99 降低 **−40.5%**（`0.37 ms → 0.22 ms`）。
  - **Hot Key 阴影缓存 + 写多自动退避**：1/64 采样识别读热点 Key，在各核本地缓存预编码的 RESP（Redis 网络协议）响应，单热 Key 读吞吐达 **4.17M ops/s**（p99 `0.455 ms`）。同时针对“写多反而得不偿失”的问题，做了**写频熔断**：若已缓存热 Key 在 1 秒内被写入 ≥ 16 次，立刻自动驱逐并进入 5 秒冷却期，避免写锁争抢与跨核缓存失效抖动（读热路径 0 额外开销）。
- **内存与慢查询自诊断**：
  - 启动默认开启硬件感知 `Auto-Config`（自动探测 SMT 超线程 / NUMA 内存拓扑 / IRQ 网卡中断 / cgroup 容器资源边界），内建 `TS.*` 自监控时序命令，以及只在命令进入慢日志时才运行的 `AUTOTUNE DIAGNOSE` 慢查询自动归因；
  - 纯 Rust 自适应 LZF 字符串压缩（内存 ≥ 80% 可自动开启，1 KiB JSON 场景 `used_memory` **−80.8%**、RSS **−66.0%**，代价是约 +8%–12% 读写 CPU 开销）。
- **三大云上灰故障零配置自愈（后台每秒采样，不在命令热路径上）**：
  1. **慢 Replica 自动保主**：Master 内存正常时只打 `SLOW_REPLICA` 预警绝不误杀；只有当 Master 内存 ≥ 85% 且某从节点持续 3 s 高积压时，自动**精准只断开这一个最慢从节点**保主，健康从节点零影响；
  2. **物理核邻居抢占（CPU Steal）避让**：每秒解析 Linux `/proc/stat` 每核 `steal%`，某分片核持续 ≥ 20% 时在允许的 CPU 集合（`cpuset`）内通过 `sched_setaffinity`（绑核系统调用）将该分片迁往健康空闲核（60 s 防抖，满核时绝不抢占其他分片的核）；
  3. **慢磁盘 / AOF `fsync` 降级**：监测 `fsync` 峰值耗时与 Linux 磁盘压力指标（`/proc/pressure/io` IO PSI），持续慢盘自动开启 `no-appendfsync-on-rewrite yes` 保护前台延迟。
- **深度阅读**：[第 6 篇：驯服倾斜、条带事务与 Lua 沙箱](06-taming-skew-transactions-and-lua-sandbox.md) | [第 10 篇：Auto-Tune 与云上灰故障自愈](10-autotune-and-gray-failure-self-healing.md)

---

#### 5. 严苛测试红线：给 AI 写的代码上“四重保险”

让 AI 写底层数据库，最怕“看起来能跑、上线就炸”。我们靠四层自动化门禁兜底：

1. **89 套未修改的官方 Redis/Valkey TCL 测试套件** + 7 大主流语言 SDK 矩阵（含 `valkey-glide`）；
2. **8 场景实时集群混沌工程套件**（`scripts/chaos_cluster.py`，36 s 零 root 全绿）：主节点 `SIGKILL`（强制杀死）、`SIGSTOP`（暂停进程）冻结 8 s 脑裂降级、ASM 槽迁移中途 `SIGKILL`、非对称断连 `PSYNC2 +CONTINUE`、淘汰风暴、慢 Replica 灰故障保主、80 ms 高 RTT 抖动网络代理——严格验证 **0 丢 `WAIT 1` 确认写、0 脑裂、0 panic**；
3. **持续 6 小时集群 Soak 稳态压测** + RESP / RDB / AOF / Cluster Bus 全路径 Fuzzing（模糊测试，持续喂入随机畸形输入）+ `memtier` A/B 性能回归门禁；
4. **主动挖掘 Valkey / Dragonfly 上游生产 Bug 与 CVE**（例如审计 Dragonfly #7913 时抓出我们自身 `DFLY FLOW` 级联复制漏断下游的真实缺陷并补齐 E2E 回归）。

- **深度阅读**：[第 12 篇：测试金字塔、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md)

---

### 四、5 秒上手与一键复现全部数据

```bash
## 1. 5 秒 Docker 体验
docker run --rm -p 127.0.0.1:6379:6379 -p 127.0.0.1:9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello rudis

## 2. 源码编译并亲自复现基准与混沌测试
git clone https://github.com/warrenzhu25/rudis.git && cd rudis
cargo build --release
python3 scripts/benchmark_multicore_suite.py
python3 scripts/test_valkey_migration.py --rudis-bin target/release/rudis --valkey-bin /path/to/valkey-server
python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis
```

> **坦诚边界**：Rudis 目前仍是 `v0.1.0` 个人项目，暂不建议直接替换核心生产 Redis。如果你对 **AI Agent + Rust 写基础设施**、**多核内存数据库** 或 **Self-Healing 云原生运维** 感兴趣，欢迎翻看完整的 [13 篇内部原理系列目录](README.md)，也欢迎提 Issue 和 PR 一起交流！

---

*[返回系列目录](README.md) · 下一篇：[第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md)*

---

## 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

---

### 1. 背景：单线程天花板与吃满 16 核的三条路线

假设你租了一台 32 物理核 Linux 虚拟机，把一个 Redis 兼容服务器绑在 16 个物理核上，再用另外 16 个物理核跑 `memtier_benchmark`（64 连接、pipeline 深度 16，即一次网络往返打包发 16 条命令）。如果被测对象是开启 `--io-threads 16` 的 Valkey 9.2，你会看到一个极具启发性的现象：`GET` 能稳步扩展到 **1.32M ops/s**，但 `SET` 却卡死在 **563K ops/s**——15 个核正忙着读写 socket、解析 RESP（Redis 文本线协议）和序列化回包，可每一条写命令依然只能挤在唯一一条主执行线程里排队。

这道单线程天花板，是 Redis 生态里最古老也最核心的架构张力。Redis 的单线程事件循环并非历史偶然，它恰恰成就了任意多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua 脚本）的天然原子性：当全进程只有一个线程会碰哈希表时，根本不存在第二个线程来偷看半成品状态或争抢指针。

真正的难题从你想把 16 核、32 核甚至 64 核都投入到“命令执行”本身那一刻开始。一旦多个 CPU 核心同时执行命令，你必须在两个世界里二选一：

1. **共享状态 + 加锁**：在共享内存里维护一张大哈希表，用互斥锁或读写锁保护桶或分区。
2. **Shared-Nothing（Thread-per-Core）**：把 keyspace 彻底切分，每个 CPU 核心独占属于自己的数据切片，核心之间只通过消息传递协作。

为什么第一条路在内存 KV 数据库上很难线性扩展？答案藏在 CPU 缓存层级里。现代服务器处理器上，每个物理核都有私有 L1/L2 缓存，内存以 64 字节的 **缓存行（cache line）** 在核间流转。只要两个核心争抢同一把锁——哪怕只是同时递增同一个原子计数器——硬件缓存一致性协议（MESI/MOESI）就必须把其他核心 L1 里的该缓存行置为失效，再通过核间互联把独占权搬运过来。本地 L1 命中约 ~1 ns，而高竞争缓存行的跨核弹跳要花几十纳秒并阻塞流水线。对于哈希表查找本身只要几十纳秒的 `GET`/`SET` 而言，锁竞争很快就会比数据库计算本身还贵。

在钻进 Rudis 源码之前，先把 Redis 生态里三大现代多核引擎并排放在一张桌子上：

| 维度 | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **执行模型** | 1 个命令主线程 + N 个 I/O 线程 | Shared-nothing C++ 协程（Helio）+ `io_uring` | Shared-nothing Rust 异步任务（Monoio）+ `io_uring` |
| **连接均衡** | 主线程 `accept()` 后轮询分给 I/O 线程 | 每线程 `SO_REUSEPORT` | 每核 `SO_REUSEPORT`（Linux 内核四元组哈希） |
| **跨核 RPC** | 无（单线程拥有全部 key） | Proactor 协程消息 + VLL 锁 | 无锁点对点 SPSC 环形通道 Mesh + 按分片批量聚合 |
| **跨 Shard `MGET`/`MSET`** | 天然串行 | 全触达 shard 获取 VLL 锁 | 4-atomic 乐观 seqlock + VLL 兜底 |
| **复制协议** | 单连接 `PSYNC` + 双通道 | 自研每 shard `DFLY FLOW` | 标准 Redis `PSYNC2` + 双通道（另兼容主端 `DFLY FLOW`） |

**Valkey 9.2** 押注极致简单与零跨核协调——当业务吞吐落在单核预算之内时优势扎实。**Dragonfly v2.1** 押注 `io_uring`（Linux 内核异步环形队列 I/O 接口）上的 shared-nothing C++ 协程，配合 **VLL**（Very Lightweight Locking，按固定顺序给涉及分片加轻量锁的并发协议）与自研 `DFLY FLOW` 复制。**Rudis** 走了第三条路：基于 `io_uring` 的 shared-nothing Rust 异步任务、激进的 **Pipeline Squashing**（把同一批流水线命令按目标分片折叠成最多一条消息）、跨 shard `MSET`/`MGET` 的乐观无锁 **seqlock**（顺序锁，读端核对版本号不变即免锁确认快照一致），同时保持与标准 Redis `PSYNC2`（增量复制协议）和 Cluster 工具链的线级兼容。

---

### 2. 架构与数据结构：单个 Rudis 核心的内部解剖

Rudis 启动时（`src/server.rs`），会拉起 `N` 个 OS 工作线程（`--threads`，默认 `min(可用核数, 8)`），并将线程 `i` 严格绑定到物理核 `i`。绑核可避免 OS 调度器迁移线程导致 L1/L2 热缓存瞬间失效。每个核心都是一台自包含的微型数据库，独占自己的事件循环、监听套接字与互不相交的 keyspace 切片：

```text
                       客户端 TCP / Unix Socket
                                  │
                  Linux 内核 SO_REUSEPORT (四元组哈希)
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
         ┌──────────────────────┐    ┌──────────────────────┐
         │ Core 0 (绑核)         │    │ Core 1 (绑核)         │
         │ Monoio io_uring loop │    │ Monoio io_uring loop │
         │ Rc<RefCell<LocalDb>> │    │ Rc<RefCell<LocalDb>> │
         │   ├─ RudisFlatTable  │◄──►│   ├─ RudisFlatTable  │
         │   ├─ TierManager     │    │   ├─ TierManager     │
         │   └─ PubSub shard    │    │   └─ PubSub shard    │
         └──────────────────────┘    └──────────────────────┘
                   ▲                           ▲
                   └── 无锁点对点 SPSC 环形通道 ──┘
                       (ShardMessage → CompactResp 64 B)
```

#### 2.1 用 `SO_REUSEPORT` 消灭中心接入调度者

传统多线程服务器用中心 acceptor 线程循环 `accept()` 再队列分发 fd，在建连风暴下易成瓶颈。Rudis 让每个核心各自绑定开启 **`SO_REUSEPORT`**（Linux 套接字选项，允许多个线程同时监听同一端口并由内核直接分流连接）的 6379 监听套接字（配置 `--unixsocket` 时共享 Unix 域套接字，并在路径超 `SUN_LEN` 时通过 `/proc/self/fd` 绕过限制），由 Linux 内核按四元组（源/目的 IP 与端口）哈希直接唤醒归属核心，全进程零中心 acceptor。

#### 2.2 `io_uring` + Monoio：把无锁隔离写进编译器

传统 `epoll`（Linux 经典的事件就绪通知接口）是**就绪通知（readiness）**模型：先 `epoll_wait()`，再对每个就绪 socket 逐一发起 `read()`/`write()` 系统调用。在数百万 ops/s 下，用户态/内核态切换与幽灵缓解开销非常显著。Linux **`io_uring`** 将其翻转为共享内存双环的**完成通知（completion）**模型：

```text
用户态 (Rudis Core i)                      Linux 内核
┌───────────────────────────┐              ┌───────────────────────────┐
│ 将 read/write/accept 等    │  SQ (提交环)  │ 消费 SQE，异步执行         │
│ 提交项 (SQE) 写入环形队列   ├─────────────►│ Socket I/O                │
│                           │              │                           │
│ 直接在用户态收割完成结果    │  CQ (完成环)  │ 将完成事件 (CQE)           │
│ (CQE)，无需额外系统调用     │◄─────────────┤ 写回环形队列               │
└───────────────────────────┘              └───────────────────────────┘
```

Rudis 核心批量写入 SQE，通过一次 `io_uring_enter` 通知内核，再直接在用户态收割 CQE。若环境禁用 `io_uring_setup`（如 Docker 默认 seccomp 返回 `EPERM`），启动探测一次后自动透明降级到 Monoio `epoll` 驱动。

同样关键的是在 Rust 里如何驱动 `io_uring`。Work-stealing 运行时 **Tokio** 可能在任意 `.await` 把任务偷到其他线程，迫使所有共享状态包进 `Send + 'static` 的 `Arc<Mutex<T>>` / `Arc<RwLock<T>>`，把跨核原子指令（`lock xadd`）和锁重新请回热路径。Rudis 采用严格 thread-per-core 的 **Monoio**：每条连接是绑定在接入核上的 `!Send` 任务（Rust 类型标记，禁止跨线程移动），**`LocalDb`**（每个核心私有的数据库实例）包装在 `Rc<RefCell<LocalDb>>` 里（普通整数 `+1/-1` 约 ~1 ns，完全留在本地 L1 缓存）。**Rust 编译器在编译期静态禁止任何其他核心碰触 Shard `i` 的哈希表、NVMe 分层存储或 Pub/Sub 表**——shared-nothing 从口头约定变成了类型系统铁律。

#### 2.3 无锁点对点 SPSC 环形 Mesh 与“带哈希跨核”

每一对有序核心 `(src, dst)` 之间分配专属的 **SPSC（单生产者单消费者）无锁环形队列**：单写者推进尾指针、单读者推进头指针，稳态下仅需普通写入配合 `Release`/`Acquire` 内存序更新（确保数据先于索引对外可见），零 CAS（比较并交换）自旋重试。

当 Core 0 解析 `key` 时，Rudis 的分片路由器（`Router::target_shard_and_hash`）一次性算出 64 位哈希 `h`（兼容 `{hash_tag}`）并映射目标核 `target`：
- `1/N` 概率命中本核（`target == 0`），直接借用 `RefCell<LocalDb>` 纳秒级同步执行，零通道开销；
- 其余 `(N-1)/N` 压入发往 `target` 的 SPSC 环，等待 64 字节栈上 **`CompactResp`**（Rudis 的紧凑应答结构）。把 `key_hash` 随消息携带过去，目标核心可直接进入 **SIMD**（单指令多数据，一条 CPU 向量指令并行比对 16 个字节）桶探测，避免二次哈希。

---

### 3. 瓶颈与优化：用 Pipeline Squashing 打平跨核税

在 16 核机器上，**每 16 条单 key 命令就有 15 条落在“错误”核心上**。如果客户端在一个 TCP 包里送来 16 命令 pipeline，朴素的逐条跨核派发会产生 15 次串行跨核往返与 15 次唤醒，反而不如单线程 Valkey。

Rudis 通过两条互补热路径彻底打平跨核税：**Pipeline Squashing**（`src/connection/squash.rs`，把整批流水线命令按目标分片折叠成单条批量消息）与**独立命令零拷贝 Scatter-Gather**（`src/router.rs`，让远端分片直接把结果写入最终槽位，省去中间拷贝）。

#### 3.1 Pipeline Squashing：把混合批次压缩成一次并行扇出

假设连在 Core 0 的客户端在一个 TCP 包里发来如下 5 条混合命令（含单 key 读写、多 key `MGET`/`DEL`、本地/远端 key 以及写后读依赖）：

```text
[0] SET user:101 "alice"       -> 归属 Shard 3
[1] MGET k:a k:b k:c           -> k:a 在 Shard 3, k:b 在 Shard 1, k:c 在 Shard 0
[2] DEL tmp:1 tmp:2            -> tmp:1 在 Shard 1, tmp:2 在 Shard 3
[3] GET user:101               -> 归属 Shard 3
[4] INCR hits                  -> 归属 Shard 0
```

1. **排空与批量解析（`client_loop.rs`）**：单次排空 socket 缓冲（上限 1,024 条命令或 1 MiB）。只要不含事务/阻塞/控制命令，直接进入流水线折叠器（`try_squash_pipeline`）。
2. **单次线性折叠（`squash.rs`）**：分配回复槽 `responses: Vec<CompactResp>`（初始 5 槽）并复用按目标分片组织的发送队列（`remote_batches[target_shard]`）：
   - `[0] SET user:101` 追加到 `remote_batches[3]`；
   - `[1] MGET k:a k:b k:c` **直接折叠进同一批**：尾部追加 3 个临时槽（`5, 6, 7`）并记录待拼接区间，本地 `k:c` 当场执行写入 `responses[7]`，远端 `k:a`/`k:b` 拆成普通 `Command::Get` 压入 `remote_batches[3]` 与 `remote_batches[1]`；
   - `[2] DEL tmp:1 tmp:2` 同样追加临时槽（`8, 9`）并记录求和区间，拆入 `remote_batches[1]` 与 `remote_batches[3]`；
   - `[3] GET user:101` 紧排在 `remote_batches[3]` 里 `[0] SET` 的后面；
   - `[4] INCR hits` 本核内联写入 `responses[4]`。

```text
Core 0 (入口核) — squash.rs 单次线性扫描完成后：

  本地当场执行完毕：
    responses[4] = INCR hits      (Shard 0)
    responses[7] = GET k:c        (Shard 0，MGET 的临时槽)

  remote_batches[1] ──(1 条消息)──► Shard 1:
    ├─ (slot=6) GET k:b
    └─ (slot=8) DEL tmp:1

  remote_batches[3] ──(1 条消息)──► Shard 3 (严格 FIFO):
    ├─ (slot=0) SET user:101 "alice"
    ├─ (slot=5) GET k:a
    ├─ (slot=9) DEL tmp:2
    └─ (slot=3) GET user:101      <-- 保证读到 "alice"！
```

3. **一次并行扇出与一次写回**：Rudis 并行刷出所有非空分片队列，总共只发 **2 条批量消息**。由于 `[0] SET` 与 `[3] GET` 操作同一 key（必同属 Shard 3）且 SPSC 环严格 FIFO，`[3] GET` 无需任何屏障即保证读到 `"alice"`。远端返回后拼接折叠的 `MGET` 数组与 `DEL` 计数，通过唯一一次 `io_uring` `write_all` 写回客户端。

在 `MGET 10 random keys, pipeline 8`（80 个随机 key 散落 16 分片）上，为每条 `MGET` 建独立事务协调器的引擎要付出 8 个协调器、约 64 条远端消息和 8 轮屏障等待；Rudis 将 8 条 `MGET` 打平为最多 **15 条批量消息**与 **1 次跨核往返**——这正是 Rudis 跑出 **1.02M ops/s**（**2.41×** Dragonfly v2.1、**2.89×** Valkey 9.2）的核心原因。

#### 3.2 独立 `MGET`/`MSET` 的零拷贝 Scatter-Gather（`src/router.rs`）

无 pipeline 的独立 `MGET`/`MSET` 拆分为非阻塞派发与收尾，靠五个复利细节榨干开销：

```text
入口 Core 0：收到单条 MGET k0..k9
  1. 单 shard 快路径？ --> 全部命中本核：0 channel 操作，直接写进 `out`
  2. 从线程本地对象池借出分桶数组（0 Vec 分配）
  3. 从池中借出 `MgetDescriptor`（预分配结果槽数组 + 原子剩余计数）
  4. 向触达的远端 shard 非阻塞发射 `ScatterMget` 批量查询消息
  5. 立刻在 Core 0 执行本地 key（与远端 shard 真正并行重叠！）
  6. 先短暂自旋等待，未完成再挂起异步通知通道
  7. 每个远端 shard 直接把结果写进各自不相交的 `descriptor.results[idx]` 槽（0 合并拷贝！）
  8. 线性序列化 `descriptor.results[0..N]` 到 `out`，归还 descriptor 与分桶数组回对象池
```

1. **不相交槽位零拷贝写回（`UnsafeCell<Option<Bytes>>`）**：远端分片直接写入共享描述符里各自不相交的下标，并用 `Release` 递减 `remaining`，零回包 `Vec` 分配与合并拷贝。
2. **本地查表与远端 RPC 重叠**：先发远端消息，再查本地 `LocalDb`。
3. **自旋优先于挂起（`cross_shard_spin()`）**：SPSC 往返仅 **1–3 µs**，先极短自旋再退化到异步挂起，省去绝大部分调度唤醒开销。
4. **线程本地对象池**：分桶 `Vec`、描述符与通知通道全链路复用。
5. **常规路径绕开 VLL 事务调度器**：仅在连续 3 次撞上并发跨核写时才退回 VLL 锁。

---

### 4. 深度工程教训

#### 教训 1：用 4-Atomic Dekker Seqlock 拯救 −98% 的跨 Shard `MSET` 锁车队崩塌

独立跨 shard `MSET`/`MGET` 必须守住 Redis 的**快照隔离**：Client A 跨 Shard 0/1 执行 `MSET k1 new1 k2 new2` 时，并发 `MGET k1 k2` 绝不能读到撕裂态 `(new1, old2)`。

初版实现沿用 Dragonfly 风格的全触达分片 VLL 锁——正确性满分，但在 16 核并发 10-key `MSET` 下，每条 `MSET` 碰触一半以上分片，任意两条并发 `MSET` 几乎必然撞车形成全局锁车队，**吞吐直接暴跌 98%**。

破局洞察（`src/router.rs:456-520`）很朴素：两个无外部同步、key 不相交的并发 `MSET` 彼此根本无需串行（符合 Redis 契约；需要写写严格串行可用 `MULTI/EXEC` 或 `{hash_tag}`），唯一不变量是不让 `MGET` 读到撕裂态。因此我们改用 **4-atomic 乐观 Seqlock**，并在连续 `XSHARD_READ_ATTEMPTS`（`3`）次撞车后退回 **VLL 兜底**防止读者饿死：

```rust
static XSHARD_WRITERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_LOCKFREE_WRITERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_LOCKED_READERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_EPOCH: AtomicU64 = AtomicU64::new(0);

const XSHARD_READ_ATTEMPTS: usize = 3;

impl XShardWriteGuard {
    pub fn lock_free() -> Option<Self> {
        XSHARD_LOCKFREE_WRITERS.fetch_add(1, Ordering::SeqCst);
        if XSHARD_LOCKED_READERS.load(Ordering::SeqCst) > 0 {
            XSHARD_LOCKFREE_WRITERS.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Some(Self { lock_free: true })
    }
}
```

前两行构成经典的 **Dekker store-then-load** 内存序屏障：

```text
写端 (lock_free)                          读端 (XShardLockedRead::begin)
──────────────────                        ────────────────────────────────
1. XSHARD_LOCKFREE_WRITERS += 1 (SeqCst)  1. XSHARD_LOCKED_READERS += 1 (SeqCst)
2. 读取 XSHARD_LOCKED_READERS   (SeqCst)  2. 读取 XSHARD_LOCKFREE_WRITERS (SeqCst)

Dekker 保证：双方至少有一方必然看到对方的递增！
  • 若写端看到 LOCKED_READERS > 0   ──► 写端主动退回获取 VLL 锁
  • 若读端看到 LOCKFREE_WRITERS > 0 ──► 读端异步让出 (20 µs) 等待写端释放守卫
```

`SeqCst`（顺序一致内存序）保证两边绝不可能同时读到 `0`。稳态下 `XSHARD_LOCKED_READERS == 0`：并发 `MSET` 通过 **`XShardWriteGuard`**（上面的无锁写守卫）全程无锁线性扩展，并发 `MGET` 验证 `writers_before == 0 && epoch_before == epoch_after` 后一轮无锁收工；极端写洪峰下读者连续 3 次撞车才短暂进入加锁读回退路径（`XShardLockedRead::begin()`）排空在途无锁写并按规范 shard ID 顺序获取 VLL 锁。

#### 教训 2：`BytesMut::split_to` 导致的 984 KiB 连接级内存驻留陷阱

在排查 Redis 官方 `unit/lazyfree` 30% 偶发失败时（另一半 `slowlog` 泄漏见[第 2 篇](02-storage-engine-and-memory.md)），我们在 `client_loop.rs` 抓出了一个隐蔽的缓冲驻留 Bug。

客户端发来 1.04 MiB 的 `SADD` 时，连接的 `BytesMut` 读缓冲自动翻倍到 **2 MiB**。解析调用 `buf.split_to(1.04 MiB)` 切走命令参数后，剩余 **984 KiB** 空闲容量仍挂在 `buf` 上。批处理结束时的收缩判断会检查缓冲容量是否超过每连接保留上限（`QUERY_BUF_KEEP_BYTES`）：

```rust
if buf.capacity() >= QUERY_BUF_KEEP_BYTES { /* 丢弃并换回新的小缓冲 */ }
```

由于 `QUERY_BUF_KEEP_BYTES` 设为 `1 MiB`，`984 KiB < 1 MiB` 刚好从阈值眼皮底下溜走！每条曾经收过 ~1 MiB 大命令的连接，在其整个生命周期里都会一直钉着近 1 MiB 内存。把 `QUERY_BUF_KEEP_BYTES` 降到 **512 KiB**（`5db23c2`）并在释放大缓冲后刷新 **jemalloc**（Rudis 使用的内存分配器）线程缓存（`df147da`），彻底堵死了该泄漏。

---

### 5. 基准测试、坦诚权衡与复现

测试环境：**32 物理核 Linux 虚拟机**（16 物理核绑给服务端，16 物理核绑给 `memtier_benchmark`，SMT 超线程兄弟核留空，64 连接、1 KiB value，3 轮 5 s 交错取中位数），对比 **Dragonfly v2.1** 与 **Valkey 9.2.0**（`--io-threads 16`）：

| 负载（16 核） | Rudis (ops/s) | Dragonfly v2.1 (ops/s) | Valkey 9.2 (ops/s) | vs. Dragonfly | vs. Valkey |
|---|---:|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2.61M** | 2.38M | 563K | 1.10× | **4.64×** |
| `GET`, pipeline 16 | **2.39M** | 1.63M | 1.32M | 1.47× | **1.82×** |
| `SET`, 无 pipeline | **544K** | 462K | 323K | 1.18× | **1.68×** |
| `GET`, 无 pipeline | **597K** | 472K | 508K | 1.27× | **1.18×** |
| `MGET` 10 随机 key, pipeline 8 | **1.02M** | 424K | 353K | **2.41×** | **2.89×** |
| `DEL` 10 随机 key, pipeline 8 | **851K** | 403K | 652K | **2.11×** | **1.31×** |

*（方法说明：早期对比 Dragonfly v1.39 时触发了 v1.39 >64 B pipeline `GET` 慢路径，曾显得快 ~5×；换用 Dragonfly v2.1 重跑后，`+47.3%` / `1.47×` 才是真实差距。）*

#### 坦诚权衡：Rudis 目前依然跑输的两个区间

1. **8 核无 pipeline `SET` 与 10-key `DEL`**：Valkey 9.2 小幅反超。核数不足以打满单主线程、又没有 pipeline 摊薄跨核跳数时，Valkey 的零跳转优势很扎实。
2. **8 核 64 KiB–256 KiB 大 value `SET`（Valkey 的 0.82×–0.88×）**：根因是**跨线程 jemalloc 释放**——Core 0 的 `query_buf` 从 Core 0 arena 分配 `Bytes`，之后由归属核 Core 5 覆盖释放，7/8 写入承受跨线程 `free`。当 payload 增至 **4 MiB**（如 vLLM KV-Cache 块）时，内存带宽主导性能，Rudis 重新反超 Valkey（**5.26 GB/s vs. 5.03 GB/s，1.05×**）。

#### 本地复现

```bash
cargo build --release
python3 scripts/benchmark_multicore_suite.py
```

---

*上一篇：[序章：为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库](00-why-we-built-rudis.md) · [返回系列目录](README.md) · 下一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md)*

---

## 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

---

### 1. 背景：每 Key 字节数既是云账单，也是延迟预算

对于内存数据库而言，**每个 key 多占的字节数就是真金白银的云账单**。即便吞吐领先竞品 2×，如果存 100M key 要多烧 30% 内存，生产团队依然会用脚投票。更棘手的是，内存问题很少在 5 s 微基准里露头——它们会伪装成凌晨三点的 **RSS**（Resident Set Size，进程实际占用的物理内存）缓慢爬升、全表 **rehash**（哈希表扩容搬迁）的长尾抖动，或一个藏着 3.5 MiB 泄漏的 CI 偶发失败。

内存布局同样是**速度**问题。L1 缓存命中仅 ~1 ns，而未命中访问主存 DRAM 需要 50–100 ns。哈希表每沿着堆指针多跳一次，CPU 就要停下来再等一条 64 字节缓存行。压紧元数据、保持查找路径连续，就能同时赢下内存与吞吐。

设计单分片哈希表（`src/table.rs:2604`）时，我们在三条路线中权衡：照搬 Valkey 链式 `dict`、复刻 Dragonfly 基于桶内位移（displacement）的 **`DashTable`**（分段式哈希表），或结合 Rust 所有权与无 `fork()` 快照打造解耦混合结构 **`RudisFlatTable`**（Rudis 自研的单分片平铺哈希表）：

| 对比维度 | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **扩容机制** | 全局 2× 倍增（`ht[0]` → `ht[1]` 渐进式 rehash） | 可扩展哈希：单段分裂（~48 KiB） | 可扩展哈希：单个 1,024 槽叶分段分裂（~48 KiB）+ buddy 自动合并 |
| **冲突与探测** | 堆分配链表指针跳转（`dictEntry*`） | 2-choice 14 槽桶 + 类 Cuckoo **displacement 位移** + 4 stash 桶 | **16 字节 SwissTable SIMD** 线性组探测 + 4 stash 槽（零位移） |
| **条目存放** | 独立堆分配 `dictEntry` + `robj` + `sds` | 直接**内联**在桶槽位里 | **探测与存储解耦**：3 B 探测元数据 + 稠密 `entries` arena |
| **空槽内存成本** | 8 B 桶指针 + 分配器碎片 | 整个桶槽宽度（~16–24 B） | **仅 3 B**（1 B 指纹 + 2 B 下标） |
| **快照遍历** | 链表指针跳转 + OS `fork()` | 跨段扫描稀疏桶槽 | **连续遍历条目数组**（天然跳过空哈希槽） |

经典链式哈希表要交两笔重税：`bucket -> dictEntry -> sds -> robj -> sds`（链表节点、字符串头与对象包装层）的多层指针跳转摧毁缓存局部性，全局倍增扩容期间 `ht[0]` 与 `ht[1]` 同时驻留拉高内存峰值。

---

### 2. 架构与数据结构：`RudisFlatTable` 与 40 字节 `RudisEntry`

#### 2.1 可扩展哈希：告别全局 Rehash

Rudis 与 Dragonfly 一样采用**可扩展哈希（Extendible Hashing）**两级索引：
- 顶层小**目录数组 `directory`**（长度 $2^{\text{global\_depth}}$），由哈希高位索引；
- 容量封顶的叶节点小表 **`RawSegment`**（每段 ~48 KiB，恰好待在 L1/L2 缓存里）。

相邻目录项可共享同一个 `RawSegment`；当分段填满（约 ~896 存活 key）时，仅分配**一个**兄弟 `RawSegment`，将两者 `local_depth` 加 1，只拆分这 ~896 个 key 并更新目录指针：

```text
分裂前 (global_depth = 2):                 Segment A 分裂后 (local_depth 1 → 2):

directory (4 槽)                           directory (4 槽)
┌────┐                                     ┌────┐
│ 00 ├──────┐                              │ 00 ├─────► RawSegment A0 (local_depth=2)
├────┤      ▼                              ├────┤
│ 01 ├───► RawSegment A (local_depth=1)    │ 01 ├─────► RawSegment A1 (local_depth=2)
├────┤                                     ├────┤
│ 10 ├──────┐                              │ 10 ├──────┐
├────┤      ▼                              ├────┤      ▼
│ 11 ├───► RawSegment B (local_depth=1)    │ 11 ├───► RawSegment B  (完全不动！)
└────┘                                     └────┘
```

仅当 `local_depth == global_depth` 时顶层 `directory` 才翻倍（只是极小的指针数组）。每次分裂微秒级完成，彻底消除全局停顿。

#### 2.2 解耦 `RawSegment` 与 `GET "user:42"` 逐比特推演

与 Dragonfly 将条目内联在 14 槽桶里做位移不同，Rudis 在每个 **`RawSegment`**（固定容量的叶节点小表，含 1,024 主槽与 4 个溢出 stash 槽）中将**探测元数据与数据本体彻底解耦**：

```text
RawSegment (1,024 主槽 + 4 溢出 stash 槽)
┌──────────────────────────────────────────────────────────┐
│ ctrl:        [u8; 1024 + 16]   1 B/槽 (EMPTY / DEL / H2)  │  <-- 16 字节 SIMD 并行探测！
│ slot_idx:    [u16; 1028]       2 B/槽 -> arena 下标       │
├──────────────────────────────────────────────────────────┤
│ entries:     Vec<RudisEntry>   40 B/存活条目（稠密存放）   │
│ last_access: Vec<u16>          2 B/存活条目（LRU / LFU）   │
│ holes:       Vec<u64>          已删空洞位图（O(1) 复用）   │
└──────────────────────────────────────────────────────────┘
```

*（将 `ctrl[0..16]` 镜像复制到 `ctrl[1024..1040]`，让任意偏移 `0..1023` 的 16 字节 **SIMD**——单指令多数据向量指令——读取零回绕分支。）*

这一刀解耦换来四个复利收益：
1. **零位移复杂度**：插入从不搬迁已有 key，最坏写入延迟可预测，用户态写时复制（CoW）快照游标极简。
2. **空哈希槽仅花 3 B 而非 42 B**：探测层可运行在舒适的 **65–70% 装载率**（平均仅 ~1.05 组 SIMD 探测），同时 40 B `entries` **arena**（稠密连续的存活条目数组）保持 **~95% 稠密**（借助 `holes` 位图 O(1) 复用已删空位）。
3. **缓存友好 SIMD 探测**：单次 L1 读出 16 个 1 字节指纹（`ctrl`），仅在 7-bit H2 指纹命中时才读 40 B **`RudisEntry`**（单条键值记录）。
4. **连续快照遍历**：`BGSAVE`/`FULLRESYNC`/`SCAN` 直接线性扫稠密 `entries`，不追链表也不跳空桶。

对照源码（`src/table.rs:2295-2340, 2777-2895`）推演一次 **`GET "user:42"`**（设 `global_depth = 3`、`dir_mask = 7`、混合哈希 `h = 0x5A00_0000_0000_1694`）：

```text
64 位混合哈希 h 的精确比特切分（高位 -> 低位）：
┌─────────────────────────┬──────────────────────────────┬─────────────────────────┐
│  高 7 位 (bits 63..57)  │  中段 global_depth 位(12..10)│   低 10 位 (bits 9..0)  │
│  (h >> 57) & 0x7F       │  (h >> 10) & dir_mask (7)    │   h & 1023 (SEG_CAP-1)  │
│  = 0x2D (45)            │  = 5                         │   = 660                 │
└────────────┬────────────┴──────────────┬───────────────┴────────────┬────────────┘
             │                           │                            │
             ▼                           ▼                            ▼
    1 字节 H2 指纹                 directory[5] -> seg_id=3     ctrl 里的起始槽位
    tag = 0x2D                    -> &self.segments[3]         idx = 660
```

1. **定位分段**：`self.directory[5]` → `&self.segments[3]`。
2. **2 条指令完成 16 路 SIMD 筛选（`pcmpeqb` + `pmovmskb`）**：一次性把 `seg.ctrl[660..676]` 读入 128 位 XMM 寄存器，与 `0x2D` 并行比对：
   ```text
   组内偏移:   0    1    2    3    4    5    6    7    8    9   10   11   12   13   14   15
   实际槽号: 660  661  662  663  664  665  666  667  668  669  670  671  672  673  674  675
   ctrl 值: [0x11,0x7A,0x80,0x2D,0x05,0xFF,0xFF,0x19,0x2D,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF]
                             ^^^^                     ^^^^
                         指纹命中！               指纹命中！(1/128 偶发碰撞)
   ```
   `match_mask` 仅第 3、8 位为 1，**瞬间排除 14/16 槽**，完全不碰 `slot_idx` 与 `entries`。
3. **验证稠密 Arena**：`trailing_zeros()` → `offset = 3` → `slot = 663` → `arena_i = seg.slot_idx[663] = 412`。核对 `seg.entries[412].key == "user:42"`，命中即原地更新 `seg.last_access[412]` 并返回。
4. **遇 `EMPTY` 立即终止**：若候选均未匹配且 `empty_mask != 0`（665 号槽为 `0xFF`），直接返回 `None`。在 65–70% 装载率下，**约 95% 查询在第一组 16 字节内一步结束**。

#### 2.3 编译期锁死 40 字节的 `RudisEntry`

在 10M key 规模下，8 字节意外填充就会多吃 80 MB 内存。Rudis 用编译期断言锁死核心尺寸（`src/table.rs:1426, 1661`，`src/compact.rs:84, 496`）：

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche 优化
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

*（Rust 的 **niche 优化**会复用类型内部未使用的比特模式来表示 `Option::None`，因此 `Option<CompactKey>` 不多占 1 字节。）*

- **`CompactKey`（24 B，内联 TTL 的键结构）**：Redis/Valkey 为带过期时间的键单独维护一张 `expires` 哈希表，Rudis 直接把过期时间嵌进键本身：
  - 不带 TTL 且 `<= 23 B` 的 key 内联于 `Inline23([u8; 23])`（0 堆分配）；
  - 带 TTL 且 `<= 18 B` 的 key 走 `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`——尾部 5 B 存 **40-bit 毫秒级过期时间戳**（覆盖约 34.8 年，1 ms 精度），依然 0 堆分配；
  - 更长 key 退回 `Heap` / `HeapTtl`（将 8 B 截止时间前置在同一堆块头部，一次缓存未命中同时取回 key 与 TTL）。
- **`CompactStr`（16 B，位压缩字符串值结构）**：任意二进制 `<= 15 B` 直接内联，受限 ASCII/十六进制最长内联至 30 B（详见[第 3 篇](03-collection-data-structures-and-memory-packing.md)），跨 jemalloc 分档时触发 **SWAR**（寄存器内并行位打包，用普通 64 位整数位移打包多字节）堆压缩，`>= 256 B` 惰性晋升为 `Shared(Box<Bytes>)` 实现零拷贝 `GET`/复制，并支持可选**自适应 LZF**（快速无损压缩，内存 `>= 80%` 时 `AUTOTUNE` 可自动开启，JSON/日志省 40%–95%）。
- **2 字节双模 LRU/LFU 时钟（`src/table.rs:1821-1860`）**：`last_access: Vec<u16>` 仅花 2 B（Valkey 需 3 B），原地切换 16-bit **LRU**（最近最少使用）秒表（约 18.2 h）或 Redis 风格高 8 位分钟 + 低 8 位对数 **LFU**（最不经常使用）计数器（`LFU_INIT_VAL = 5`），切换零额外内存。

---

### 3. 瓶颈与优化：分配器分档边界与 Buddy 自动合并

#### 3.1 为什么 1 KiB 场景比 Valkey 省 204 B/key（−15.2%）

真实 RSS 往往由 **jemalloc 分档（size class）** 决定：内存分配器会把每次堆申请向上取整到固定规格的档位（如 32 B、48 B、1,024 B、1,280 B），只要多出 1 字节就会白白浪费整个尾部。在 **1 KiB** 随机二进制场景下，Rudis 为 **1,142 B/key**，Valkey 9.2 为 **1,346 B/key**（−15.2%）：

```text
Valkey 9.2 (1,024 B value):
  [sds 头 (5–9 B)] + [1,024 B 数据] + ['\0' (1 B)] = ~1,034 B
  └── 刚好越过 jemalloc 1,024 B 边界！
      jemalloc 向上取整到 1,280 B bin ──► 每个 key 白白浪费 246 B！（另加 robj）

Rudis (1,024 B value):
  Box<[u8]> = 精确 1,024 B（无前缀头、无 '\0' 终止符）
  └── 严丝合缝落进 jemalloc 1,024 B bin ──► 0 B 分档浪费！
```

我们在判断堆压缩是否划算的函数（`CompactStr::heap_pack_pays`）中贯彻同样纪律：把 40 B 压成 35 B 省不下 1 字节（都落入 jemalloc 48 B bin），故跳过压缩省 CPU；把 36 B 压成 32 B 能从 48 B bin 掉进 32 B bin，每 key 实省 16 B。

#### 3.2 Buddy 自动合并与空闲紧缩

大规模删除后，一对相邻的兄弟分段（buddy segments）合计条目降至 `<= 256`（远低于 ~896 分裂线防止反复抖动）时，后台收缩步骤（`shrink_step`）自动将其合并回收。

---

### 4. 深度工程教训

#### 教训 1：30% 偶发失败的 `unit/lazyfree` 背后藏着 3.5 MiB/条 `slowlog` 泄漏

Redis 官方 `unit/lazyfree` TCL 用例先用一条 100K 参数的 `SADD` 建大集合，再调用 `UNLINK`（异步后台删除）并断言 RSS 显著下降。连续数周它在 CI 中有 ~30% 失败率。我们没有调大 sleep 糊弄过去，而是在 `UNLINK` 后拉出分配器统计：100K 集合确实已释放，却有 **3.5 MiB 永久钉在进程里**。

追查调用栈直指 `src/slowlog.rs`（记录超时慢命令的环形缓冲）：那条巨型 `SADD` 触发了慢日志，记录函数先把全部 100K 参数克隆进 `Vec<Bytes>`，再调用 `argv.truncate(31)`——**忘了缩容**。Rust 的 `Vec::truncate` 只降 `len` 不降 `capacity`，导致每条大参数慢命令都在慢日志环形队列里拖着 3.5 MiB 空壳容量，直到被 128 条新慢日志挤掉。

三处精准改动彻底根治：
1. 克隆*之前*先截断 `argv`（`2819ba4`），源头不超过 31 槽；
2. lazyfree `UNLINK`/`FLUSH` 后主动刷新 jemalloc 线程缓存（`thread.tcache.flush`，`df147da`）；
3. 调整 jemalloc 归还空闲页的衰减计时器 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`），顺带把 10M key 稳态 RSS 压低 ~10%。

#### 教训 2：消灭 `RawSegment` 分裂后 150+ MiB 的 `Vec` 倍增尖峰（`5326374`）

10M key 规模下 `RudisFlatTable` 有 ~15,000 个独立 `RawSegment`，任何单段过度分配都会被放大 15,000×。批量导入时我们发现峰值 RSS 远高于稳态 `used_memory`。

审计分段插入逻辑（`RawSegment::insert_at`）揪出了 Rust `Vec` 默认倍增陷阱：分段从 ~896 key 分裂成两个 ~448 key 子段后，子段恰好按 448 槽精确预留容量。紧接着**下一条** `self.entries.push(entry)` 看到 `len == capacity == 448`，立刻触发 **2× 倍增**，容量瞬间跳到 `896`——每段白白多分配 **448 个空 40 B 槽（~18 KiB/段）**，全表烧掉 **150+ MiB**！

改为有界 **64 槽 `reserve_exact` 步进扩容**（后续在[第 3 篇](03-collection-data-structures-and-memory-packing.md)进一步升级为 jemalloc 分档精确对齐）并把空闲回收（`trim_step`）阈值从 12.5% 收紧到 6.25% 后，倍增尖峰彻底消失，10M key 导入耗时仍稳定在 **4.9 s**。

---

### 5. 基准测试、坦诚权衡与复现

使用 `scripts/benchmark_memory.py`（8 线程，填充**不可压缩随机二进制字节**，避开 `DEBUG POPULATE` 用全同占位符扭曲压缩对比）：

| 数据集 | Rudis (B/key) | Valkey 9.2 (B/key) | Dragonfly v1.39 (B/key) | vs. Valkey |
|---|---:|---:|---:|---:|
| **10M × 32 B** | **94.1** | 89.0 | **87.0** | +5.7% |
| **1M × 1 KiB** | **1.14K** | 1.35K | **1.12K** | **−15.2%** |

*（进程总 RSS：10M × 32 B 为 Rudis 0.90 GiB、Valkey 0.85 GiB、Dragonfly 0.87 GiB；1M × 1 KiB 为 Rudis 1.09 GiB、Valkey 1.27 GiB、Dragonfly 1.10 GiB。1 KiB 精确单键均值为 1,142 vs. 1,346 vs. 1,116 B/key。）*

#### 坦诚权衡：32 B 场景的逐字节账本

32 B 随机二进制下 `94.1 B/key` RSS（`used_memory` `85.3 B/key`）的精确拆解：
- `40 B` — `RudisEntry`（`24 B` `CompactKey` + `16 B` `RudisValue`）
- `2 B` — `last_access` LRU/LFU 时钟
- `~4.5 B` — 65–70% 装载率摊薄后的 `ctrl` + `slot_idx`
- `~2.5 B` — `entries` arena 冗余
- `32 B` — 堆上 `Box<[u8]>`（精确落入 jemalloc 32 B bin）
- `~13 B` — 目录数组、段头与 jemalloc 页元数据

Dragonfly 的内联 DashTable 在极小 32 B 不可压缩值上仍领先 ~7 B/key；作为回报，Rudis 导入 10M key 仅需 **3.7–4.9 s（Valkey 需 14.3 s，快 2.92×–3.86×）**，并在 1 KiB 场景比 Valkey 省 **15.2%**（204 B/key）。

#### 本地复现

```bash
cargo build --release
python3 scripts/benchmark_memory.py
```

---

*上一篇：[第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md) · [返回系列目录](README.md) · 下一篇：[第 3 篇：集合数据结构、位压缩小字符串与原生扩展](03-collection-data-structures-and-memory-packing.md)*

---

## 第 3 篇：集合数据结构、位压缩小字符串与原生扩展

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

---

### 1. 背景：小对象密度与大集合扩展性的钢丝

在[第 2 篇](02-storage-engine-and-memory.md)里，我们拆解了 `RudisFlatTable` 如何用可扩展哈希与 40 字节 `RudisEntry` 让顶层键空间既快又紧凑。但真实生产远不止 `GET` 和 `SET`：业务缓存和队列塞满了**小字符串**（UUID、十六进制摘要、短 Token）、带字段级 TTL 的 **Hash**、有界队列 **List**、**Set**、**Sorted Set（ZSet）**、**阻塞弹出**与 **`SORT`**，以及越来越多的 **JSON 文档**与**概率过滤器**。

每一种集合数据结构都是在两股相反力量间走钢丝：
1. **小对象密度**：千万级 10 字段 Hash、20 元素 List 或 64 B 字符串中，多套一层 `Box`、一次 `Vec` 倍增或踩中 **jemalloc 分档（size class）** 边界（分配器会把每次堆申请向上取整到固定规格，浪费多余尾部），都会让内存暴涨 20%–50%。
2. **大集合扩展性**：单个 Hash、Set 或 ZSet 膨胀到几十万成员时，`HSET`、`SPOP`、`ZADD` 绝不能退化成 `O(N)` 延迟悬崖。

---

### 2. 架构与数据结构

#### 2.1 多字母表位压缩小字符串（`CompactStr`，`src/compact.rs`）

`RudisValue`（Rudis 统一的值枚举，`src/table.rs:1381`）与 **`CompactStr`**（Rudis 字符串值结构，`src/compact.rs:713`）在编译期均锁死在 **16 字节**（1 B 标签 + 15 B 负载）。通过**位压缩（bit-packing）**——把受限字符集中的每个字符压进 4–7 比特而非完整的 8 比特字节——Rudis 最多能**零堆分配直接内联** 30 个字符：

| 编码层级 | 长度 (B) | 位宽 (bit/字符) | 字符集与说明 | 堆分配 |
| :--- | :--- | :--- | :--- | :--- |
| 内联原始 (`Inline15`) | `0..=15` | 8 | 任意二进制字节 | **0 B** |
| 内联 7-bit (`Packed17`) | `16..=17` | 7 | 全 ASCII（`0x00..=0x7F`），64 位寄存器并行打包（SWAR） | **0 B** |
| 内联 6-bit (`Packed6A`/`6B`) | `18..=20` | 6 | 字母数字 + `:-` 或 `_.` | **0 B** |
| 内联 5-bit (`Packed5A`/`5B`) | `21..=24` | 5 | 十六进制/ISO 时间戳，或小写 + `:-_./ ` | **0 B** |
| 内联 4-bit (`Packed4`) | `25..=30` | 4 | 小写十六进制 `0-9a-f` | **0 B** |
| 堆上位压缩 (`HeapPacked*`) | `25..=255` | 4–7 | 仅在压缩后落入**更小一级 jemalloc 档位**时启用 | 紧凑堆块 |
| 自适应 LZF (`HeapCompressed`) | `256..=16 MiB` | LZF | 可选（`string-compression yes` 或 `AUTOTUNE`）；需省 `>= 20%` 且跨档位 | 压缩堆块 |
| 原始堆 / 共享 (`Heap`/`Shared`) | 任意 / `>= 256` | 8 | `Shared(Box<Bytes>)` 首次读取惰性晋升以支持零拷贝回包 | 原始字节 |

#### 2.2 Hash：`SmallHash` → 基于 `PageStore` 的 `PackedHash`（`src/smallhash.rs`、`src/packedhash.rs`）

遵循 `hash-max-listpack-entries`（默认 **512**）与 `hash-max-listpack-value`（默认 **64 B**）两层切换：

- **小 Hash 层（`SmallHash`，Rudis 的单块紧凑小哈希）**：仅持一个 8 B 裸指针（`NonNull<u8>`），指向单次精确堆分配 `[count: u32][len: u32][pairs...]`（每对用 **varint** 变长整数——小长度仅占 1 B——编码为 `[varint flen][field][varint vlen][value]`）。去掉 `Box<Vec<...>>` 省下 32 B 与一次指针跳转，5 B field + 5 B value 总计 **12 B**。
- **大 Hash 层（`PackedHash`，Rudis 的分页大哈希）**：打包进 4 KiB **`PageStore`**（Rudis 的分页内存池，`src/pagestore.rs:21`）页，由 `hashbrown::HashTable<H>` 存放 4 B `u32` 句柄（`page << 12 | offset`，超过 $2^{20}$ 页自动升级 `u64`），第 0 页直接内联。等长 `HSET` 原地覆写；半页失效时 `PageStore::compact` 原地紧缩并重指桶。
- **零开销字段 TTL（`HEXPIRE` / `HPEXPIRE` / `HTTL` / `HPERSIST`）**：存放在稀疏侧表（`hash_field_expires`）。无字段 TTL 的 Hash 付 0 字节，读取仅一次 `is_empty()` 短路，过期触发标准 `hexpired`/`del` 键空间通知。

#### 2.3 List：`PackedList` 与 `SmallCollectionArena`（`src/packedlist.rs`、`src/allocator.rs`）

相比 `VecDeque<Bytes>` 每元素 32 B 句柄，**`PackedList`**（Rudis 的分块双端列表）采用针对 jemalloc 调优的 `VecDeque<Chunk>`：

```text
PackedList { chunks: VecDeque<Chunk>, len: usize }
  ├── Chunk::Packed(Vec<u8>)   // <= 63 B 短元素，最大 4,092 B 负载 + 4 B 头 = 精确 4,096 B
  │     [count: u16][head: u16][ ... 头部预留空隙 ... ][len][bytes][rev_len][len][bytes][rev_len]
  │                                                    ▲ buf[head..]
  └── Chunk::Big(Bytes)        // > 63 B 长元素：直接零拷贝共享 Bytes
```

每条短元素编码为 `[varint len][bytes][reversed varint len]`，支持两端 O(1) 遍历；`LPUSH` 写向 `head` 前空隙，`LPOP` 前移 `head`。4 B 头嵌在 `Vec<u8>` 内部让 `Chunk::Packed` 保持 24 B（免装箱放入 32 B 枚举），满块精确卡在 **4,096 B**（避开 5,120 B 进位）。

#### 2.4 Set：`SmallSetEntry` → `Box<PackedSet>`（`src/table/set.rs`、`src/packedset.rs`）

在 `SMALL_SET_LIMIT = 64` 处晋升：

```rust
pub enum RudisSet {
    Small(Vec<SmallSetEntry>),               // <= 64 成员：{ hash: u64, member: CompactKey }
    Full(Box<crate::packedset::PackedSet>),  // > 64 成员：加 Box 将 RudisSet 锁在 24 B
}
```

`Small` 缓存 64 位 `hash` 做整数预过滤；`Full` 将成员打包进 `PageStore` 并以 4 B `u32` 句柄索引。

#### 2.5 Sorted Set（ZSet）：`PackedZSet` → `Box<ZIndex>`（`src/packedzset.rs`、`src/zindex.rs`）

- **小 ZSet 层（`PackedZSet`，Rudis 的单块连续有序集合，`<= 128` 项且成员 `<= 64 B`）**：按 `(score, member)` 严格升序压进单块连续缓冲：`[score: 8 B f64 LE][mlen: varint][member: mlen bytes]`。20 个 16 B 成员仅占 **500 B**（精确落入 512 B 档位）。
- **大 ZSet 层（`ZIndex`，Rudis 的单拷贝大有序集合索引）**：每条 `(score, member)` 在 `PageStore<H>` 中**只存一份**，配两套 4 B 句柄索引：哈希表支持 O(1) `ZSCORE`，两级有序句柄段（每段最多 127 个句柄，预分配 128 × `u32` = 精确 **512 B** jemalloc 档位）支持范围查询。`ZADD` 改分原地写 8 B 并只挪 4 B 句柄，`ZPOPMIN`/`ZPOPMAX` O(1)，`ZRANK`/`ZRANGE` 按段跳跃 `O(len / 127)`。

#### 2.6 跨分片阻塞唤醒（`BlockHub`）与 `SORT`（`src/block.rs`、`src/connection/command/keys.rs`）

所有阻塞命令（`BLPOP`/`BRPOP`/`BLMPOP`、`BLMOVE`、`BZPOPMIN`/`BZPOPMAX`、`XREAD BLOCK`）由每端口 **`BlockHub`**（Rudis 的阻塞等待注册表）统一协调：
- **无阻塞零锁快路径**：检查是否存在等待者仅需一次最轻量的 `Relaxed` 原子读（无内存屏障），空闲时 `LPUSH`/`RPUSH`/`ZADD`/`XADD` 完全不碰互斥锁。
- **FIFO 唤醒与跨分片 `BLMOVE`**：等待者挂入按 `(db_idx, key)` 组织的 `flume`（Rust 多生产者通道库）通道；跨分片 `BLMOVE` 先预留元素再唤醒客户端在双分片锁下原子搬运。
- **集群槽迁移防死等（`unblock_lost_slots`）**：槽位迁走时立刻以 `-MOVED` 唤醒阻塞客户端，杜绝 `timeout = 0` 永久挂起。

`SORT` / `SORT_RO` 统一支持 List、Set、ZSet，完整实现集群槽校验、`BY` 字符串/Hash 模式解析、数值/`ALPHA` 排序、`LIMIT`、多 `GET` 投影与原子 `STORE`。

#### 2.7 原生 Rust JSON 与概率数据结构（`src/json.rs`、`src/probabilistic.rs`）

在 Redis 生态里，`JSON.*`、**布隆过滤器**（`BF.*`，无假阴性的紧凑成员检测结构）、**布谷鸟过滤器**（`CF.*`，支持删除的概率成员过滤器）、**Count-Min Sketch**（`CMS.*`，流式频次估算结构）与 **Top-K**（`TOPK.*`，有界内存热项追踪器）是**外部 C 模块**（`RedisJSON`、`RedisBloom`），带来 **FFI**（跨语言调用接口）开销与额外持久化适配。Rudis 将它们**原生编译进 Rust 核心引擎**：
- **零模块边界**：直接存于 `LocalDb`，原生支持 RDB/AOF、`PSYNC2` / `DFLY FLOW` 复制与 `ASM` 在线槽迁移。
- **抗恶意输入加固**：`JSON.*` 强制 128 层路径段数与递归深度上限防止栈溢出 DoS；概率结构提前校验容量与误判率边界，防止恶意参数触发数 GB OOM。
- **取舍**：内置编译使二进制略增 ~2 MB；需要严格标准 Redis 命令面时可通过 `--enable-experimental-commands no` 关闭。

---

### 3. 瓶颈与优化

1. **分段扩容函数 `RawSegment::grow_arena` 的 jemalloc 分档精确对齐（`src/table.rs:2111-2136`）**：该函数负责扩容哈希分段的稠密条目数组。固定步长常向 jemalloc 申请尴尬字节数（如 25,000 B），被向上取整到 28 KiB/32 KiB 造成**每段高达 8 KiB 尾部浪费**。将目标字节数直接对齐到 jemalloc 档位（512 B / 2 KiB / 4 KiB / 8 KiB 阶梯）再除以 `40`（`size_of::<RudisEntry>()`），使 64 B ASCII 字符串 **ΔPSS**（加载数据后进程实际新增的按比例分摊物理内存）从 `139 B/key` 降至 **`118 B/key`（−15.4%）**。
2. **零分配 `HGETALL` 与 `CompactStr` 直写 RESP**：
   - 旧 `HGETALL` 返回 10 字段 Hash 需 **41 次堆分配**（1 个 `Vec` + 20 个 `Bytes` 拷贝 + 临时缓冲）；流式序列化函数（`write_hgetall_resp`）直接写出借用的 `&[u8]` 切片，实现 **0 堆分配**。
   - `GET` 命中堆上位压缩字符串时由 `write_resp_bulk` 直接解码写入连接发送缓冲；`SET` 等长覆写由 `try_overwrite_in_place` 原地重打包，零 `malloc`/`free`。
3. **`PackedList` 精确预分配与 `SmallCollectionArena` 回收**：两端写入辅助函数为单块批量写入精确预分配；清空集合时外壳回收到分片私有的 **`SmallCollectionArena`**（空集合外壳复用池），避免高频队列撞击分配器。

---

### 4. 深度工程教训

#### 教训 1：Rust 枚举膨胀与 `PackedZSet`（ZSet ΔPSS 直降 −28.5%）

Rust 枚举体积由**最大变体**决定。给 `RudisSet::Full` 和 `RudisZSet::Full` 装箱之前，每个 3 元素小 Set 或 20 元素小 ZSet 都背负着完整的 `size_of::<ZIndex>()`（~256 B）空壳！装箱 `Full(Box<ZIndex>)` 将 `RudisZSet` 压回 **32 B**，叠加用连续 `PackedZSet`（500 B）替代 `Vec<(OrderedScore, CompactKey)>`（1,024 B），把 50K×20 ZSet ΔPSS 从 `48.0 MB` 砍到 **`34.3 MB`（−28.5%）**，追平 Dragonfly v2.1（`33.9 MB`）。

#### 教训 2：`PackedSet::spop` 的 1.50 ms p99 尾延迟悬崖

压测中用 `SPOP 200` 排空 200K 成员 Set 时，同核其他客户端的 p99 飙升至 **1.50 ms**。根因是每次 `SPOP` 都从开放寻址表的 0 号桶重头扫过已被挖空的前半张表！引入持久化扫描游标（`pop_cursor`，`src/packedset.rs:30, 108-120`）后，整个排空过程大约只扫描表一遍。

---

### 5. 基准测试、坦诚权衡与复现

测试环境：**32 物理核 Linux 虚拟机**（独立冷启动进程、关闭持久化、jemalloc dirty-page decay 后采集 Linux `/proc/<pid>/smaps_rollup` 的 ΔPSS）：

#### 5.1 小字符串 ΔPSS（500K Keys，4 分片）

| 负载（500K keys） | Rudis (B/key) | Valkey 9.2 (B/key) | Dragonfly v2.1 (B/key) | 编码方式 | vs. Valkey |
| :--- | ---: | ---: | ---: | :--- | ---: |
| **15 B ASCII** | **69.6** | — | — | 内联（0 堆分配） | — |
| **30 B hex** | **69.4** | — | — | 4-bit 内联（0 堆分配） | — |
| **32 B hex** | **86.0** | — | — | 4-bit 堆压缩（16 B 档） | — |
| **48 B ASCII** | **103** | 102 | — | 7-bit 堆压缩 | +1.0% |
| **64 B ASCII** | **118** | 117 | 119 | 7-bit 堆压缩 | +1.0% |
| **64 B hex** | **103** | 117 | — | 4-bit 堆压缩（32 B 档） | **−12.2%** |

*（64 B ASCII 在 `grow_arena` 档位对齐后由 139 B/key 降至 118 B/key；64 B hex 比 Valkey 9.2 省 14.2 B/key。）*

#### 5.2 全量集合 ΔPSS（8 线程，[`docs/benchmarks/memory_footprint.md`](../../benchmarks/memory_footprint.md)）

| 场景 | 净负载 (MB) | Rudis (MB) | Valkey 9.2 (MB) | Dragonfly v2.1 (MB) | vs. Valkey | vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **200K Strings × 1 KiB** | 197 | 217 | 254 | **193**\* | **−14.8%** | +12.4% |
| **100K Hashes × 10 字段** | 39.0 | 53.2 | **47.1** | 51.9 | +12.9% | +2.4% |
| **50K ZSets × 20 成员** | 23.3 | 34.3 | **23.5** | 33.9 | +46.0% | +1.2% |
| **50K Lists × 20 元素** | 30.9 | 48.3 | **38.7** | 51.9 | +24.8% | **−7.0%** |

*\* 1 KiB 场景写入全同字符 `"v" * 1024`，触发 Dragonfly 内联压缩；面对不可压缩随机 1 KiB 数据时 Dragonfly 回到 1.0× 以上，Rudis 稳定 1.10×。*

#### 坦诚权衡：Valkey 至今占优势的三个结构原因

1. **`listpack`（Valkey 用于小集合的紧凑字节数组）变长整数编码**：在 `50K ZSets × 20`（**23.5 MB** vs. Rudis **34.3 MB**）中，Valkey 用 1–4 B 编码小整数分数；Rudis 保留定长 8 B `f64` 换取无分支比较与精确浮点往返。
2. **单表 `kvobj`（Valkey 融合键/值的对象头）vs. 每分片段余量**：Valkey 9.2 将元数据融合进单张全局表；Rudis 付出少量每分片 `RawSegment` + `SmallCollectionArena` 余量，换取无锁多核扩展与无 `fork()` 快照。
3. **纯整数 Set**：Rudis 暂未特化 `intset`（Redis 专为纯整数集合设计的有序数组），在 100% 整数 Set 上牺牲少许内存换取统一的集合操作路径。

#### 本地复现

```bash
cargo build --release
python3 scripts/benchmark_memory.py
python3 scripts/benchmark_subsystems.py
```

---

*上一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md) · [返回系列目录](README.md) · 下一篇：[第 4 篇：无 `fork()` 持久化、并行复制与零停机在线迁移](04-persistence-replication-and-zero-downtime-migration.md)*

---

## 第 4 篇：无 `fork()` 持久化、双通道复制与零停机迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

十五年来，Redis 做持久化与主从复制的杀手锏一直是一个 Unix 系统调用：`fork()`。每当 Redis 需要落一份时间点 **RDB**（Redis 二进制全量快照）文件（`BGSAVE`）、重写压缩 **AOF**（Append-Only File，逐条记录写命令的追加日志），或给新从节点发送全量数据时，它就调用一次 `fork()`，借助 Linux 虚拟内存的**写时复制（Copy-on-Write，CoW）**页表——父子进程先共享物理内存页，只有发生写入时内核才拷贝被改动的页——冻结时间点视图，让子进程慢慢落盘或发往网络，父进程继续接流。

在单线程 C 进程里，`fork()` 极其巧妙；但在现代多线程 **`io_uring`**（Linux 异步 I/O 环形队列接口）引擎里，`fork()` 是绝对禁区——活跃的 `io_uring` 提交/完成环与 16 条工作线程根本无法安全跨越 `fork()`。即便在单线程 Redis/Valkey 中，`fork()` 也隐藏着高写入负载下的致命税负：页表复制停顿与 4 KiB 页级 CoW 内存尖峰，常常在流量最高峰把 **RSS**（常驻物理内存占用）打翻倍并击穿尾延迟。

本篇沿五段式工程脉络完整拆解 Rudis 的无 `fork()` 持久化与复制引擎：

1. **背景原理：** 为什么 `fork()` 页级 CoW 在高写入下失控，以及 **`PSYNC2`**（Redis 增量/全量复制同步协议）在线上的工作方式。
2. **核心架构：** 用户态 Key 级 CoW（`AofImage`）、双通道复制、零落盘流式 RDB 解复用与分片直连 **`DFLY FLOW`**（Dragonfly 的每分片并行复制协议）。
3. **瓶颈与优化：** 全量同步提速 **3.14×**（`3.05 s` → `0.97 s`，`594 MB/s`）与 SIMD 向量化 **LZF**（Redis RDB 内置的快速无损压缩算法）解压（>3× 提速）。
4. **深度工程教训：** 为什么内存 `Vec<u8>` 比临时文件 `mmap`（内存映射文件 I/O）慢 35% 直到换上 **`memfd_create`**（创建纯内存匿名文件描述符的 Linux 系统调用）、共享 `AofImage` 的多库 `SELECTDB` 帧污染，以及 60 MB/s 写入下的单连接重连风暴。
5. **基准实测：** 正面对比 Valkey 9.2.0 / 8.1.9 与 Dragonfly v2.1 / v1.39，包含 **659 MB/s** 在线 Valkey 迁移实测。

---

### 1. 背景原理：为什么 `fork()` 伤筋动骨，以及 `PSYNC2` 如何工作

#### `fork()` 页级 CoW 的隐性代价

Linux 进程通过多级页表将虚拟地址映射到 4 KiB 物理 DRAM 页框。64 GiB 的 Redis 实例调用 `fork()` 时，内核虽然不会立刻拷贝 64 GiB 数据，但会复制父进程页表并将所有可写页标为只读。两重代价接踵而至：

1. **`fork()` 同步停顿：** 64 GiB 堆对应约 16M 条页表项（约 128 MiB 页表），复制它们发生在 `fork()` 内部，事件循环会被完全冻结数十至数百毫秒。
2. **256× 写入内存放大：** 硬件 MMU 以 **4 KiB** 为最小权限粒度。改动一个 8 字节计数器或 16 字节 Key 会触发缺页中断，逼迫内核分配并拷贝整张 4,096 字节内存页。由于哈希表 Key 随机散落，5 秒 `BGSAVE` 期间只要改写 5%–10% 的 Key，往往就会把进程几乎每一张页都写脏——这就是 Redis 运维手册要求“至少预留 50% 空闲内存”的根源。

而在 shared-nothing、thread-per-core 引擎中，POSIX `fork()` 只保留发起调用的那一条线程，其余核心的分配器 arena 与内核 `io_uring` 环全部失效。我们必须从零构建彻底无 `fork()` 的持久化与复制体系。

#### `PSYNC2` 协议机制

Rudis 与 Redis/Valkey 的 `PSYNC2` 保持 100% 双向协议兼容。从节点连接主节点后发送 `PSYNC <replid> <offset>`：

- **部分重同步（`+CONTINUE`）：** 主节点维护固定大小的环形复制积压缓冲区（replication backlog）。只要从节点的 `<offset>` 仍在缓冲区内，主节点只需补发缺失字节流。
- **全量同步（`+FULLRESYNC <replid> <offset>`）：** 新节点或落后过多的从节点需要先接收完整的时间点 RDB 快照，再紧跟快照期间产生的实时写入命令。在**无盘复制**模式下，主节点以 `$EOF:<40-hex-mark>\r\n<rdb bytes><40-hex-mark>` 帧直接流式写入 TCP socket，随后无缝衔接实时 RESP 流。

---

### 2. 核心架构：用户态 Key 级 CoW、双通道复制与零落盘流式加载

#### 用户态 Key 级 CoW（`AofImage`）

时间点 $T$ 的快照只需防住一种竞态：客户端在后台游标扫到某个 Key *之前*将其覆盖或删除。Rudis 在用户态通过 `AofImage`（Rudis 的用户态 Key 级快照迭代器，位于 `src/aof.rs`、`src/replication.rs`）以三步彻底解决：

```text
  传统 Redis/Valkey：fork() 页级 CoW
  ─────────────────────────────────────────────────────────────────────
  客户端改动 16 B Key ──► 硬件缺页中断 ──► 内核拷贝整张 4,096 B 内存页
  （最高 256× 内存放大；高写入下 RSS 往往接近翻倍）

  Rudis：用户态 Key 级 CoW（AofImage）
  ─────────────────────────────────────────────────────────────────────
  1. 协调逻辑切点（ReplicationHub::apply_token，<1 ms）
     Shard 0..N 统一打上同一个快照 epoch T。
     （跨 shard 的 MSET / MULTI-EXEC 要么完整在 T 之前，要么完整在 T 之后。）

  2. 每 Shard 增量扫描（与正常客户端请求穿插执行）
     [RawSegment 0] [RawSegment 1] ... [RawSegment k] ──► ~2 MiB RDB v11 分块
          ▲
          └── 游标按小步长向前推进

  3. 实时写入的旧值钩子（仅当被改 Key 位于游标前方时触发）
     客户端执行 SET k "new_val"
       ├─► 先将 k 的旧值（"old_val"）序列化写入快照缓冲
       ├─► 为 k 打上“epoch T 已导出”标记
       └─► 再将 SET k "new_val" 真正写入 DashTable
```

1. **极短协调切点（`ReplicationHub::apply_token`）：** 通过不到 1 ms 的同步屏障短暂挡住跨 shard 写入，让所有分片在完全一致的逻辑切点登记 epoch $T$，确保跨核 `MSET` 与 `MULTI/EXEC` 绝不被撕裂。
2. **每 Shard 增量遍历：** 各分片在服务正常请求的间隙按小步长扫描本地 `RawSegment`（分片哈希表的定长连续内存段），核间完全无锁，持续产出 ~2 MiB 的标准 RDB v11 分块。
3. **Key 级旧值钩子：** 写入命中游标前方的 Key 时，先序列化变更前旧值并标记已导出，再应用新写入。同一套迭代器也直接驱动 **Multipart AOF** 无 `fork()` 重写。

#### 双通道复制（`repl-rdb-channel yes`，默认开启）

传统单连接 `PSYNC2` 在传输 RDB 期间无法发送实时写入，增量命令只能不断堆积在主节点的 `client-output-buffer-limit replica`（主节点为落后从节点排队写命令的内存上限，超限即强断连接）中。Rudis 实现了兼容 Valkey 8 / Redis 8 的**双通道复制**（默认开启）：从节点建立第二条专用于大块 RDB 传输的 TCP 连接，让主复制连接得以实时排空前台写入命令。

#### 零落盘流式 RDB 解复用与分片直连 `DFLY FLOW`

经典全量加载有两重叠加开销：先等整份 RDB 落盘/缓冲完毕，再让每个分片从头扫完 100% 的 RDB 并丢弃 $(N-1)/N$ 的 Key。Rudis 用两条互补路径同时消灭它们（`src/redis_rdb.rs`、`src/replication.rs`）：

```text
外部迁移（Valkey / Redis -> Rudis，走 PSYNC2）：
  TCP 分片 -> StreamingRdbDemuxer（增量 CRC64，Shard 0 零 LZF 解压）
                ├──► Shard 0：SIMD LZF 解压 + 并行写入 staging ShardDb
                ├──► Shard 1：SIMD LZF 解压 + 并行写入 staging ShardDb
                └──► ... Shard N-1  ──► OP_EOF + CRC64 校验通过 ──► 原子切换！

内部复制（Rudis <-> Rudis，走 DFLY FLOW，`CONFIG SET repl-parallel-flows yes`）：
  Master Shard 0 ──TCP flow 0──► Replica Shard 0（直写 staging ShardDb，零重哈希！）
  Master Shard 1 ──TCP flow 1──► Replica Shard 1（直写 staging ShardDb，零重哈希！）
  ...
  Master Shard N-1 ─TCP flow N-1─► Replica Shard N-1（全量与增量双路 100% 并行！）
```

- **外部迁移（`PSYNC2` + `StreamingRdbDemuxer`）：** `StreamingRdbDemuxer`（单遍流式 RDB 路由器）在收到 TCP 分片的同时即时解析 Key 头、增量计算 CRC64 校验和，并将未解压的压缩载荷直接路由至归属分片；各分片在本地并行解压并写入暂存 `ShardDb`（每核私有内存键值存储），收到 `OP_EOF` 后原子切换。
- **Rudis 内部复制（`DFLY FLOW`）：** 主节点每个分片通过独立 TCP 连接直连从节点对应分片，运行在各自 `io_uring` 事件循环上，省去重哈希并实现全量与增量 100% 并行。

---

### 3. 瓶颈与优化

#### 全量同步 Profile 排查：3.14× 加速（`9825e1c`）

初版 `PSYNC2` 在 8 线程环回同步 **1M × 512 B**（`524 MB` RDB / `577 MB` RAM）耗时 **3.05 s**（`189 MB/s`）。双端 Profile 暴露了三大瓶颈，各占约三分之一时间：

1. **主节点串行序列化：** `stream_full_sync` 逐分片拉取并同步 `write_all`，7 个核心空转且 CPU 与网络 I/O 无法重叠。
2. **从节点 524M 次 `memcmp`：** 用朴素 `buf.windows(40).position(|w| w == mark)` 查找 `$EOF:<40-hex-mark>` 吃掉了约 1.5 s 纯 CPU。
3. **8× 重复全量 CRC64：** 8 个分片各自对 524 MB 映射文件独立跑了一遍完整 CRC64 校验。

三管齐下（`9825e1c`）：

```text
  主节点（8 Shard 并行）                            从节点（流式接收 → 并行加载）
  ─────────────────────                             ───────────────────────────
  Shard 0 ─► [0xFE 0x00 | ~2 MiB RDB] ─┐            ┌─► SIMD memchr::memmem::find（39 B carry）
  Shard 1 ─► [0xFE 0x00 | ~2 MiB RDB] ─┼─► TCP ─────┤
  ...                                  │   Writer   ├─► 滑动 8 B 尾部 ──► 边收边算 CRC64
  Shard 7 ─► [0xFE 0x00 | ~2 MiB RDB] ─┘            │
                                                    └─► memfd_create + mmap ──► 8 Shard 并行加载
                                                        （crc_verified = true，零重复校验！）
```

- **主节点并行序列化 + `SELECTDB` 前缀：** 所有分片并发序列化 ~2 MiB 分块并汇聚到统一 TCP Writer，每块前缀 2 字节 RDB `SELECTDB`（`0xFE <db>`，用于告知加载器后续 Key 所属的逻辑数据库编号），确保乱序汇聚的字节流对 Rudis/Redis/Valkey 均保持 100% 合法 RDB v11。
- **SIMD `memmem` + 39 字节边界 Carry：** 用 `memchr::memmem::find` 配合 39 字节 `carry` 缓冲区捕获跨越相邻 TCP `read()` 的 40 字节 EOF 标记，零回扫。
- **收包循环内流式 CRC64：** `RdbSpool`（从节点 RDB 接收缓冲器）用 8 字节滑动尾数组 `tail: [u8; 8]` 边收边算 `crc64_update`，校验通过后设置 `crc_verified = true`，所有 8 个分片直接跳过重复校验。

结果：**1M × 512 B** 从 **3.05 s → 0.97 s**（**3.14×**，**594 MB/s**）；**2M × 64 B**（`153 MB` RDB / `246 MB` RAM）从 **1.05 s → 0.47 s**（**2.25×**，**528 MB/s** / **4.29M keys/s**）。

#### 向量化 LZF 解压

将 RDB LZF 解压中的逐字节 `Vec::push` 替换为安全 Rust SIMD 原语——`resize`（`back == 1` 走 `memset`）、`extend_from_within`（`back >= len` 走 `memcpy`）与倍增拷贝——使 RDB 加载 CPU 开销下降 **>3×**，同时将 Adaptive LZF 在 JSON 负载下的 `GET` 额外开销压至 **+8%**，换取 **−80.8% `used_memory`** 与 **−64.4% RSS** 节省。

---

### 4. 深度工程教训

#### 教训 1：为什么内存 `Vec<u8>` 比落盘 `mmap` 慢 35% — 以及 `memfd_create` 的逆转（`2e65902`）

实现无盘加载（`repl-diskless-load=on-empty-db`）时，直觉告诉我们把 RDB 留在内存 `Vec<u8>` 里必然比写临时文件再 `mmap` 更快。但 `545 MiB`（`1M × 512 B`）3 轮 A/B 实测狠狠打了脸：

| 无盘加载缓冲方案（`1M × 512 B`，`545 MiB` RAM） | 耗时 (s) | 吞吐 (MiB/s) | 磁盘写入 (MB) | 提升 |
| :--- | ---: | ---: | ---: | ---: |
| `disabled`（临时文件 + `mmap`） | 1.13 | 484 | 524 | 基线 |
| `on-empty-db`（`Vec<u8>`） | 1.52 | 360 | 0 | −35% |
| **`on-empty-db`（`memfd_create` + `mmap`）** | **1.25** | **437** | **0** | **+21% vs. `Vec`** |

根因正是 `$EOF:<mark>` 帧格式：无盘主节点事先不知道总长度，`Vec::with_capacity(1 MiB)` 只能一路几何倍增（2 → 4 → … → 512 → **1,024 MiB**）。每次扩容 jemalloc 都要申请新的连续大块并整块 `memcpy`，接收 524 MB 数据竟在内存里搬运了 **~1.5 GB**！而 `write()` 写临时文件实际直接落入 Linux Page Cache，按 4 KiB 增量分配、零拷贝，随后 `mmap()` O(1) 映射。

Linux 原生解法（`2e65902`）是 **`libc::memfd_create`**（创建纯内存、无磁盘路径的匿名文件描述符）：创建匿名纯内存 fd（`MFD_CLOEXEC`，零磁盘 I/O、只读容器可用），socket 数据直接 `write_all` 按 4 KiB `shmem` 页无拷贝增长，收尾 O(1) `mmap(PROT_READ, MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)` 包装为 `Bytes::from_owner`，加载完毕 drop 后 `munmap` 立即 100% 归还内核。

#### 教训 2：多库 `SELECTDB` 帧与共享 `AofImage` 流污染（`2249e22`）

并行分片 RDB 汇聚要求每块前缀 2 字节 `SELECTDB`（`0xFE <db>`），以保证多 DB 场景下标准 RDB 加载器与 `StreamingRdbDemuxer` 均严格合法。但该优化合入当晚，`unit/cluster/atomic-slot-migration` CI 立刻挂掉：因为 `AofImage` 被 `BGSAVE`（二进制 RDB）、从节点全量同步（二进制 RDB）与原子槽迁移（`AofImage::start_migration`，输出文本 RESP `RESTORE`）三处复用，2 字节二进制 `0xFE 0x00` 被直接插进了 ASM 的文本 RESP 流，瞬间破坏目标端协议帧。

用 `self.migration.is_none()` 守卫 `SELECTDB` 输出后问题彻底修复——这也印证了共享流式迭代器必须把线协议格式边界显式编码在状态机中。

#### 教训 3：60 MB/s 写入下的单连接 `PSYNC` 断开风暴

在 **60 MB/s** 持续写入 + 32 MB `client-output-buffer-limit replica` 压测下，单连接 `PSYNC` 在 RDB 发完前就撑爆了主节点输出缓冲，主节点断开从节点防 OOM，从节点立刻重连重头全量同步，连续循环 **13–18 次**始终无法建链。启用双通道复制（`repl-rdb-channel yes`）后，实时写入通过主通道即刻排空，从节点**首次尝试约 2.30 s 即完成建链**，零断开。

---

### 5. 基准实测与取舍

#### 高写入并发下双通道全量同步（对比 Valkey 9.2.0 与 Dragonfly v2.1）

测试环境：**32 物理核 Linux VM**（`taskset` 隔离：Master 6 核、Replica 6 核、`memtier_benchmark` 6 核；`400K × 256 B` 数据集，同步全程持续 `SET` 写入；完整报告见 [`docs/benchmarks/replication_dual_channel.md`](../../benchmarks/replication_dual_channel.md)）。**ΔPSS**（按比例分摊常驻内存增量）衡量同步期间主节点实际新增的物理内存：

| 引擎 / 模式 | 全量同步 (s) | Master ΔPSS (MB) | 复制缓冲 (MB) | 前台写入 (ops/s) | P99 (ms) | 相对 Valkey 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rudis 0.1.0（双通道 ON，默认）** | **0.535** | 45.3 | **4.45** | **845K** | 0.99 | **13.1×** |
| **Rudis 0.1.0（双通道 OFF）** | **0.254** | 68.8 | 14.1 | 795K | 1.10 | **27.5×** |
| **Valkey 9.2.0** | 6.99 | 261 | 215 | 556K | 1.03 | 1.00× |
| **Dragonfly v2.1** | 0.618 | **23.9** | N/A\* | 703K | **0.82** | 11.3× |

> \* Dragonfly 未填充 `INFO memory` 的 `mem_total_replication_buffers` 字段，其主节点物理内存峰值增量直接取自 `/proc/<pid>/smaps_rollup`（`23.9 MB`）。

- **双通道 ON vs. OFF：** 主节点峰值复制缓冲降低 **−68.4%**（`14.1 MB` → `4.45 MB`），峰值 ΔPSS 降低 **−34.1%**（`68.8 MB` → `45.3 MB`），前台写入提升 **+6.2%**，p99 降低 **−10.2%**。
- **对比 Valkey 9.2.0：** 全量同步快 **13.1×**，复制缓冲小 **48.3×**（Valkey 几乎触及 256 MB 强断阈值），主节点 ΔPSS 低 **5.75×**，前台写入高 **+52.0%**。
- **对比 Dragonfly v2.1：** 全量同步快 **13.5%**，前台写入高 **+20.2%**；Dragonfly 借助每分片 `DFLY FLOW` 拥有更低的主节点 ΔPSS（`23.9 MB` vs. `45.3 MB`）。
- **坦诚取舍：** 在 ~100 MB 小数据集上，单通道因为直接走增量流式解复用而更快（`254 ms` vs. `535 ms`），双通道则先写入 `memfd_create` 再并行加载；但在多 GB 高写入场景下，双通道是防止 `client-output-buffer-limit` 断开风暴的关键保障。

#### 写入并发下的无 `fork()` `BGSAVE` 与冷加载（历史对比：Valkey 8.1.9 与 Dragonfly v1.39）

测试集：**1M × 1 KB** 不可压缩随机数据（~1 GB，8 物理核 + 真实 NVMe；完整报告见 [`docs/benchmarks/rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)）：

| 引擎（8 物理核） | 空闲保存 (s) | 保存带宽 (MB/s) | 写入 `SET` (ops/s) | 保留率 (%) | P99 (ms) | P99.9 (ms) | CoW +PSS (MB) | 冷加载 (s) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Rudis 0.1.0 (RDB)** | **1.97** | 504 | **1.31M** | **90.5** | **1.01** | **2.72** | **52.5** | **1.04** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 | 126 | 194K | 45.4 | 7.78 | 16.9 | 224 | 2.97 |
| **Valkey 8.1.9 (8×1 多进程)** | 1.25 | 792 | 1.64M | 87.0 | 0.75 | 3.71 | 941 | 0.40 |
| **Dragonfly v1.39 (RDB)** | 17.4 | 57.1 | 728K | 80.2 | 1.18 | 4.00 | 729 | 2.78 |
| **Dragonfly v1.39 (Native DFS)** | 4.52 | 197 | 624K | 72.0 | 1.65 | 5.38 | 29.0 | 0.38 |

Valkey 8×1 多进程虽能并行提速空闲保存与冷加载，但在写入并发下 8 进程同时 `fork()` 导致峰值内存暴涨 **+941 MB**（`+70.6%`，接近 2× 内存）；Rudis 保持单端口与标准 `dump.rdb`，写入保留率 **90.5%**，CoW 增量仅 **+52.5 MB**（`+4.8%`，比 Valkey 8×1 省 **17.9×**，比 Dragonfly RDB 的 `+729 MB` / `+67.0%` 省 **13.9×**）。

#### 零停机 Valkey 迁移与并行 `DFLY FLOW`（8 核）

| 场景（8 线程） | 基线耗时 (s) | 基线带宽 (MB/s\*) | 优化后 (s) | 优化带宽 (MB/s\*) | 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Valkey → Rudis 在线迁移**（`201K` Keys，`133 MB`） | 0.33 | 401 | **0.20** | **659** | **1.64×** |
| **Rudis → Rudis 流式 `PSYNC2`**（`1M × 512 B`，`544 MiB`） | 1.25 | 436 | **0.85** | **641** | **1.47×** |
| **Rudis → Rudis 原生 `DFLY FLOW`**（`1M × 512 B`，`544 MiB`） | 1.25 | 436 | **0.69** | **790** | **1.81×** |

> \* 第 1 行为十进制 MB/s；第 2–3 行为 `544 MiB` 数据集的二进制 MiB/s。

- **Valkey → Rudis 在线迁移：** 比 Dragonfly v1.39 快 **1.06×**，切流写停顿仅 **0.39 ms**（快 **75×**），并支持反向复制自动回滚。
- **Rudis → Rudis `DFLY FLOW`：** 比缓冲 `PSYNC2` 快 **1.81×**，比零落盘流式 `PSYNC2` 快 **+23.2%**。
- **取舍：** `DFLY FLOW` 要求主从两端均为 Rudis；从 Redis/Valkey 迁移或复制时，Rudis 自动回退至标准 `PSYNC2` + 零落盘流式 RDB 解复用。

#### 自行复现

```bash
cargo build --release
## 高写入下双通道全量同步（对比 Valkey 9.2.0 与 Dragonfly v2.1）
python3 -u scripts/benchmark_replication_dual_channel.py \
  --keys 400000 --val-size 256 --threads 6 \
  --master-cpus 0-5 --replica-cpus 6-11 --client-cpus 12-17
## Valkey -> Rudis 在线零停机迁移
python3 scripts/test_valkey_migration.py \
  --rudis-bin target/release/rudis \
  --valkey-bin /path/to/valkey-server \
  --dragonfly-bin /path/to/dragonfly
## 端到端复制与 DFLY FLOW 测试套件
cargo test --release --test e2e_replication -- --test-threads=1
```

---

*上一篇：[第 3 篇：集合数据结构与内存紧凑编码](03-collection-data-structures-and-memory-packing.md) | 下一篇：[第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容](05-cluster-ha-and-live-autoscaling.md) | [系列目录](README.md)*

---

## 第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

在生产环境用 Redis 或 Valkey 跑一套经典的“1 主 + 2 从”（**1M+2R**）高可用架构，SRE 必须面对一笔众所周知的运维税：要么在 3 个数据节点外再额外部署 **3 个独立 Redis Sentinel 进程**（Redis 的外部监控守护进程，负责监测主节点故障并提升从节点，使进程数、配置语法、监控告警与 TLS 证书轮换全部翻倍），要么直接上 **6 节点 Redis Cluster**（3 主 3 从，因为 Redis Cluster 规定只有持槽主节点才有投票权）。

即便上了分片集群，在线弹性扩缩容也是下一个痛点：流量洪峰需要在线**扩容（`3M → 4M`，即 3 主扩至 4 主）**，低谷期需要在线**缩容（`4M → 3M`）**降本，但传统逐 Key `MIGRATE` 每迁 25 MB 动辄耗时数十秒，还会用 `-TRYAGAIN` 撕裂多 Key 命令并引发 `ASK` 重定向风暴。

本篇按五段式结构拆解 Rudis 的高可用与集群弹性扩缩容体系：

1. **背景原理：** Redis Cluster 四大基石、1M+2R 为何被迫依赖 Sentinel，以及传统 `MIGRATE` 的痛点。
2. **核心架构：** 零 Sentinel 1M+2R 高可用（`cluster-replica-votes yes`，在主节点少于 3 个时允许从节点参与故障切换投票的配置项）、少数派 `CLUSTERDOWN` 脑裂隔离，以及无 `fork()` 步进式 CoW 原子槽迁移（ASM）。
3. **瓶颈与优化：** 将 ASM `PING` 卡顿从 `2.40 s` 压至 `<0.50 s`、`250 µs / 128 KiB` 协作式节流，以及从写暂停窗口摘除同步 `fsync()`（强制将缓冲数据刷入物理磁盘的系统调用）。
4. **深度工程教训：** 不阻塞 `io_uring` 的掉电安全 `nodes.conf` 持久化，以及步进式 CoW 迁移中的协作式分片与 64 MiB 背压。
5. **基准实测：** 3 轮 `SIGKILL` 混沌切主（`3.42 s` **RTO**——恢复时间目标，即主节点宕机到新主恢复可写的耗时；零 **`WAIT 1`** 丢写，其中 `WAIT 1` 要求每条写入阻塞至至少 1 个从节点确认）与三方在线扩缩容实测（扩容 `0.24 s`，**3.66×** Dragonfly / **107×** Valkey；缩容 `0.23 s`，**1.36×** Dragonfly / **360×** Valkey）。

---

### 1. 背景原理：Redis Cluster 基石与传统重分片痛点

#### Redis Cluster 的四个核心原语

Redis Cluster 不依赖 ZooKeeper 或 etcd，完全靠四个机制自洽运转：

1. **16,384 哈希槽与 Hash Tag：** Redis Cluster 将整个键空间划分为 16,384 个固定逻辑分区（**哈希槽**），任意 Key 通过 `slot = CRC16(key) mod 16384` 映射归属槽。包含花括号（如 `user:{42}:profile`、`user:{42}:cart`）时仅哈希第一对 `{...}` 内子串，确保关联 Key 落入同一槽以支持原子多 Key 命令。
2. **Gossip 协议（`PING`/`PONG`、`PFAIL` → `FAIL`）：** 节点通过集群总线端口（`client_port + 10000`）交换心跳。超时未回 `PONG` 标为主观下线 `PFAIL`，超过半数投票节点达成共识后升级为客观下线 `FAIL` 并全网广播。
3. **Epoch 与按复制进度选举：** 单调递增的 `currentEpoch` / `configEpoch` 为拓扑变更定序。主节点 `FAIL` 后，从节点递增 `currentEpoch` 发起 `FAILOVER_AUTH_REQUEST`，投票者每 epoch 仅投一票且优先选复制偏移量最新者。
4. **`MOVED` 与 `ASK` 客户端重定向：**

```text
  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（不拥有 slot 1042）
     ▲                                        │
     │  -MOVED 1042 10.0.0.2:6379             │  （永久变更：slot 1042 已归节点 B；
     └────────────────────────────────────────┘   客户端更新本地槽位路由表）

  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（slot 1042 正迁往节点 B，该 Key 已迁走）
     ▲                                        │
     │  -ASK 1042 10.0.0.2:6379               │  （临时跳转：客户端向节点 B 发送 ASKING + GET
     └────────────────────────────────────────┘   仅此一次，暂不覆盖本地槽位路由表）
```

#### 1M+2R 的投票死结与传统 `MIGRATE` 的瓶颈

标准 Redis Cluster 中**只有持槽主节点有投票权**。1 主 2 从场景下主节点一死，剩余投票者为 0，两个存活从节点永远凑不够**法定多数派（quorum，批准切主所需的严格过半票数）**，只能外挂 3 个 Sentinel 进程。

同时，传统逐 Key 迁移（`CLUSTER SETSLOT MIGRATING/IMPORTING` + `MIGRATE`）存在三大顽疾：逐 Key 同步往返阻塞事件循环、半迁移槽上的多 Key 命令报 `-TRYAGAIN`，以及持续的 `ASK` 重定向风暴。Redis 8.4 引入**原子槽迁移（ASM）**（`CLUSTER MIGRATION IMPORT/CANCEL/STATUS`），以整段槽为原子单位执行快照、增量追赶与瞬间交接，彻底消除半迁移态。

---

### 2. 核心架构：零 Sentinel 高可用与步进式 CoW ASM

#### 零 Sentinel 1M+2R 高可用（`src/cluster.rs`）

给 3 个 Rudis 节点加上 `--cluster-enabled yes --cluster-replica-votes yes`，把 `0..16383` 全槽分给 `n0`，让 `n1`/`n2` 执行 `CLUSTER REPLICATE`（或运行 `scripts/setup_ha.sh`）。无需任何 Sentinel 进程，3 个节点即组成原生兼容 Sentinel 协议（`SENTINEL MASTERS`/`REPLICAS`/`GET-MASTER-ADDR-BY-NAME`、`+switch-master` Pub/Sub 及 HTTP `/readyz/master`）的自愈高可用组。

核心逻辑浓缩在 `ClusterHub::replicas_vote`（`src/cluster.rs` 中的集群投票资格判断）一行代码中：

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

当开启 `cluster-replica-votes` 且持槽主节点少于 3 个时，所有节点（主+从）均参与投票，多数派阈值为 `3 / 2 + 1 = 2`；一旦未来扩容至 3 主以上标准分片集群，`replicas_vote` 自动关闭，零配置切回标准主节点投票语义。

#### 毫秒级 `SIGKILL` 切主与脑裂隔离

```text
  t=0.00 s       t≈2.00 s           t≈2.50–3.20 s         t≈3.29 s             t≈3.38 s
  ────────       ────────           ─────────────         ────────             ────────
  n0 被 SIGKILL  n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 推送
  复制 TCP 断开  pfail+me >= 2 ──►  按复制 offset 投票    接管 0..16383 全槽   +switch-master
  PONG 中断      广播 FAIL <n0_id>  n1 胜出（票数 >= 2）  /readyz/master=200   Sentinel SDK 切流
```

1. **`t = 0.00 s`：** `n0` 骤死，`n1`/`n2` 复制链路断开且停止收到 `PONG`。
2. **`t ≈ 2.00 s`：** 超过 `cluster-node-timeout`（`2000 ms`）后双方标 `PFAIL`，满足 `pfail_reports + me >= 2` 升级为 `FAIL` 并全网广播。
3. **`t ≈ 2.50–3.20 s`：** 从节点递增 `current_epoch` 按复制进度投票，数据最新者拿到 `votes >= 2` 胜出。
4. **`t ≈ 3.29 s`：** 胜出者 `n1` 提升为新主（`repl.make_master()`）、接管全槽、广播 `FAILOVER_ANNOUNCE`、将 HTTP 就绪探针 `/readyz/master` 翻为 `200`，并更新 Sentinel 发现接口。
5. **`t ≈ 3.38 s`：** Shard 0 每 100 ms 排空待发切主事件并推送 `+switch-master`，触发 Sentinel SDK 毫秒级切流。
6. **旧主自动降级回流（`0.16–0.53 s`）：** `n0` 恢复后见 `n1` 更高 `config_epoch`，自动降级为从节点追赶新主。

**少数派脑裂隔离（`update_cluster_state`，Rudis 的集群健康度评估器）：** 网络分区导致的**脑裂**（被孤立的旧主在多数派选出新主后仍继续接收写入）比 `SIGKILL` 更危险。持槽主节点一旦发现 `reachable_voters < total_voters / 2 + 1`（1M+2R 即 `1 < 2`），立即标记集群不可用、拒绝所有写入（`-CLUSTERDOWN`）并将 `/readyz/master` 翻为 `503`。即便网络恢复，旧主仍维持 `rejoin_delay = node_timeout.clamp(500, 5000)` ms 隔离窗口，确保通过 gossip 学到新主 epoch 并降级后才重新接流。

#### 无 `fork()` 步进式 CoW 原子槽迁移

Rudis 的 ASM 直接复用[第 4 篇](04-persistence-replication-and-zero-downtime-migration.md)中的用户态 Key 级 CoW 快照引擎（`AofImage`）：

```text
  源节点（N Shard）                                       目标节点
  ────────────────                                        ────────
  1. 步进式 CoW 快照（250 µs / 128 KiB 切片，
     与正常客户端命令穿插执行）─────────────────────────►  批量 RESTORE 流
     [64 MiB 背压上限防止源节点 OOM]                       （每应用 32 条命令主动让出）
  2. 尚未导出 Key 的实时写入：
     先导出旧值快照 + 写入追加进增量缓冲 ───────────────►  严格保序的增量流
  3. 尾段极短写暂停（窗口内零 fsync！）─────────────────►  原子槽位交接
                                                          （零多 Key 撕裂！）
```

---

### 3. 瓶颈与优化

#### 从 2.40 s 卡顿压到 <0.50 s：步进式 CoW 重构

初版 ASM 采用单次同步遍历导出迁移槽，虽然严格原子，但在 **100K × 1 KB** 压测下把源节点 `PING` 卡死了 **2.40 s**（约 5 s/GB）。重构为步进式用户态 CoW（`AofImage`）后，即便在 Debug 构建下最慢 `PING` 也降至 **<0.50 s**，并发 `INCR` 保持严格精确一次。

#### 摘除在线扩缩容（`3M → 4M → 3M`）中的两大隐性瓶颈

首次三方在线扩缩容压测（`scripts/benchmark_autoscaling.py`）中，Rudis 扩容已领先 Valkey 约 93×（`0.27 s` vs. `25.2 s`），但 Profile 暴露了两个延迟瓶颈：

1. **快照步长过粗（`1 ms / 1 MB`）：** 每分片快照步进函数（`migration_image_step`，位于 `src/shard.rs`）单步占用 `io_uring` 事件循环长达 `1 ms` / `1 MB`，将前台 p99 推高至 `8.87–12.6 ms`。
2. **写暂停窗口内触发同步 `fsync()`：** 目标端接管槽位的 `take_slots()` 与源端 `DONE` 均同步调用 `save_config()`，两次 `sync_all()` 磁盘刷盘直接在客户端写暂停窗口里卡住 **40–50 ms**！

三处精准修复（`src/shard.rs`、`src/asm.rs`、`src/cluster.rs`）：
- **细粒度 ASM 协作预算：** 将单步快照预算收紧至 **`250 µs` / `128 KiB`**（`ASM_SAVE_STEP` / `ASM_IMAGE_PIECE_BYTES`，收发双端让出粒度细化 4×，目标端每应用 32 条命令主动 yield）。
- **合并式异步落盘（`save_config_async()`）：** `take_slots()` 与 `DONE` 立即解除写暂停，由单条合并后台线程异步落盘 `nodes.conf`——**`io_uring` 线程零 `fsync()`**。
- **低延迟交接与 3 路并发缩容：** 交接排空循环先 `8 × yield_now()` 再 `100 µs` 休眠，缩容阶段开启 `M3 → M0/M1/M2` 三路并发排空。

优化后扩容耗时从 `0.27 s`（`90.2 MB/s`，max `33.4 ms`）降至 **`0.24 s`（`103 MB/s`，max `24.0 ms`）**；缩容耗时直接砍半，从 `0.51 s`（`48.0 MB/s`，max `38.9 ms`）降至 **`0.23 s`（`108 MB/s`，max `18.5 ms`）**。

---

### 4. 深度工程教训

#### 教训 1：掉电安全的 `nodes.conf` 持久化与 `io_uring` 解耦

`nodes.conf` 记录节点的持久化集群身份（`currentEpoch`、`configEpoch`、节点 ID、主从关系与槽位图）。上线前持久性审计发现 `src/cluster.rs` 原本直接 `std::fs::write(&tmp)` 后立刻 `rename`，既未对临时文件 `sync_all()` 也未 `fsync` 父目录——在 `ext4`/`xfs` 延迟分配下，若 `rename` 后瞬间掉电，重启后会得到 **0 字节 `nodes.conf`**。

改为标准掉电安全序列（`write tmp → file.sync_all() → rename → sync_parent_dir()`）后彻底堵住了数据丢失隐患，但若在 `take_slots()` / `DONE` 里同步执行，立刻会给 ASM 交接注入 40–50 ms 磁盘刷盘卡顿。正确的系统设计必须兼顾两半：**完整 `sync_all() + sync_parent_dir()` 掉电一致性，配合单线程合并式异步队列（`save_config_async()`）**，让崩溃安全永远不阻塞 `io_uring` 主事件循环。

#### 教训 2：步进式 CoW 迁移中的协作式分片与背压边界

即便彻底消灭了 `fork()`，不受约束的用户态快照迭代器依然可能饿死前台协程或撑爆源节点内存。两条硬不变量守住了可预测性：
- **亚毫秒级协作切片（`250 µs / 128 KiB`）：** 同时约束单步 CPU 时间与字节数，让正常 `GET`/`SET` 协程公平共享 `io_uring` 循环，将最大交接尖峰压低最高 52%。
- **64 MiB 强背压上限：** 发送流水线最多领先目标端确认进度 `64 MiB`，慢网络或高负载目标节点绝不会拖垮源节点内存。

---

### 5. 基准实测与取舍

#### 零 Sentinel 1M+2R 高可用混沌演练（`scripts/soak_ha.py`）

连续 3 轮强杀当前主节点（`SIGKILL`，`cluster-node-timeout 2000`），全程持续 `WAIT 1` 确认写入：

```text
[Round 1] killed n0 -> elected n1 | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1 -> elected n2 | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2 -> elected n1 | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42 s max=3.54 s
```

#### 三方在线集群扩缩容对比（`3M → 4M → 3M`，历史对比：Dragonfly v1.39 与 Valkey 8.1.9）

测试环境：**32 物理核 Linux VM**（Master 绑核 `[8-15]`、HA 模式 Replica 绑核 `[16-23]`、压测端 `[0-7]`；数据集 `100K × 1 KB`，在线持续 50:50 `SET`/`GET` 流量下迁移 **4,096 槽 / 24.9K Keys / 24.4 MB**；完整报告见 [`docs/benchmarks/autoscaling.md`](../../benchmarks/autoscaling.md)）。全部四组测试均实现 **0 丢 Key、0 报错**。

##### 在线扩容（`3M → 4M`，4,096 槽 / 24.4 MB）

| 引擎 | 耗时 (s) | 带宽 (MB/s) | 吞吐保留 (%) | P99 (ms) | 最大尖峰 (ms) | 相对 Valkey 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9（`MIGRATE`） | 25.2 | 1.0 | 56.7 | 15.4 | 31.0 | 1.00× |
| Dragonfly v1.39（`DFLYCLUSTER`） | 0.87 | 28.1 | **86.8** | **3.99** | 53.2 | 29.0× |
| Rudis 0.1.0（优化前） | 0.27 | 90.2 | 76.2 | 8.87 | 33.4 | 93.3× |
| **Rudis 0.1.0（优化后）** | **0.24** | **103** | 79.7 | 8.05 | **24.0** | **107×** |

##### 在线缩容（`4M → 3M`，4,096 槽 / 24.4 MB）与 4M 稳态

| 引擎 | 耗时 (s) | 带宽 (MB/s) | 吞吐保留 (%) | P99 (ms) | 最大尖峰 (ms) | 4M 稳态 (ops/s) | 相对 Valkey 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9（`MIGRATE`） | 80.9 | 0.3 | 62.0 | 13.8 | 32.7 | 965K | 1.00× |
| Dragonfly v1.39（`DFLYCLUSTER`） | 0.31 | 79.5 | 83.3 | **4.16** | 55.6 | 388K | 261× |
| Rudis 0.1.0（优化前） | 0.51 | 48.0 | 74.8 | 12.6 | 38.9 | 1.01M | 159× |
| **Rudis 0.1.0（优化后）** | **0.23** | **108** | **83.4** | 8.18 | **18.5** | **981K** | **360×** |

- **对比 Dragonfly v1.39：** 扩容快 **3.66×**（`0.24 s` vs. `0.87 s`），缩容快 **1.36×**（`0.23 s` vs. `0.31 s`），4M 稳态集群吞吐高 **2.53×**，最大延迟尖峰低 **2.22×–3.00×**。
- **对比 Valkey 8.1.9：** 扩容快 **107×**、缩容快 **360×**，吞吐保留率高 **+23.0 pp**，p99 低 **−47.6%**。
- **坦诚取舍：** Dragonfly 通过更保守的迁移速率（`28.1 MB/s` vs. `103 MB/s`）在迁移期间维持了更低的稳态 p99（`3.99–4.16 ms` vs. `8.05–8.18 ms`）；Rudis 则快 **3.66×** 完成扩缩容，且最大交接延迟尖峰显著更低（`24.0 ms` vs. `53.2 ms`）。

#### 生产 HA 副本同步与多核节点扩缩容

| 拓扑（`4,096` 槽 / `24.4 MB`） | 阶段 | 耗时 (s) | 带宽 (MB/s) | P99 (ms) | 稳态吞吐 (ops/s) | 丢 Key |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **HA（`3M+3R ↔ 4M+4R`）** | 在线扩容 | **0.35** | 69.1 | 6.41 | 1.10M | 0 |
| **HA（`3M+3R ↔ 4M+4R`）** | 在线缩容 | **0.25** | 98.1 | —\* | 1.10M | 0 |
| **多核节点（`3M×4T ↔ 4M×4T`）** | 在线扩容 | **0.17** | 147 | 7.51 | 1.64M | 0 |
| **多核节点（`3M×4T ↔ 4M×4T`）** | 在线缩容 | **0.16** | 153 | 6.40 | 1.64M | 0 |

> \* HA 扩容前台吞吐保留 **82.0%**，缩容最大延迟尖峰 **26.0 ms**；多核节点（`12 → 16` 核）迁移速率 **150K–156K keys/s**；主从全检 **0 丢 Key**。

#### 自行复现

```bash
cargo build --release
## 三方在线扩缩容基准（Rudis vs. Dragonfly vs. Valkey）
python3 scripts/benchmark_autoscaling.py
## 零 Sentinel 1M+2R 高可用混沌测试（3 轮 SIGKILL + WAIT 1 校验）
python3 scripts/soak_ha.py
```

---

*上一篇：[第 4 篇：无 `fork()` 持久化、双通道复制与零停机迁移](04-persistence-replication-and-zero-downtime-migration.md) | 下一篇：[第 6 篇：驯服数据倾斜、1.19M tx/s 分片事务与每核无锁 Lua 沙箱](06-taming-skew-transactions-and-lua-sandbox.md) | [系列目录](README.md)*

---

## 第 6 篇：驯服数据倾斜、1.19M tx/s 分片事务与每核无锁 Lua 沙箱

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

在均匀随机 Key 分布下，任何 thread-per-core 数据库都能轻松跑出漂亮的线性扩展曲线。但真实生产流量从来不是均匀的，它总会在四个经典场景下击穿朴素的 shared-nothing 架构：

1. **Hot-Slot 热点槽倾斜（`{tenant_a}:*`）：** 在 Redis Cluster 中，`{hash_tag}` 会把带相同标签的 Key 固定到 16,384 个哈希槽中的同一个槽；单个热门标签把 100K 个 Key 全部打进 1 个核，另外 7 个核围观，同时把同核上所有“吵闹邻居”槽的 p99 尾延迟拖爆。
2. **Single Hot Key 单极热 Key（`config:global`）：** 单个字符串 Key 吃掉 50%+ 的 `GET` 流量，7/8 的连接每次读都要跨核发 mailbox。
3. **跨分片原子 Lua 与 `MULTI/EXEC`：** Key 分布在不同核心上，脚本与事务既要严格原子性，又不能在逆序并发下死锁或形成 **2PL（两阶段锁）锁护航**（事务拿着一把锁干等另一把锁，导致多核退化为串行排队）。
4. **80% `MGET` / 20% `MSET` 混合流水线：** 全局乐观版本号在纯读或纯写下表现优异，一旦读写并发立刻雪崩退化。

本篇按五段式结构复盘 Rudis 如何在守住**线性一致性**（每次读取都能按统一全局顺序看到最新完成的写入）的同时逐一攻克这四大难题：

1. **背景原理：** 为什么朴素 shared-nothing 在倾斜与跨核原子场景下会崩盘。
2. **核心架构：** 每核独立无锁 **Lua VM**（在数据库内部原子执行用户 `EVAL` 脚本的嵌入式 Lua 虚拟机）与沙箱加固、`ShardTxLock` 无护航 **VLL**（Very Lightweight Locking，按序获取分片/Key 锁的极轻量事务锁协议）、两层自动热点槽打散、每核强一致热 Key 阴影缓存，以及 Key 分条**顺序锁（seqlock**，读者在读写前后校验版本号、仅在并发写入递增版本时重试）+ 流水线 VLL `MULTI/EXEC`。
3. **瓶颈与优化：** 跨核原子 Lua 提速 **+7.00×**（`89.0K ops/s`）、混合 `MGET`/`MSET` 提速 **+7.40×**（`377K ops/s`）、流水线 `MULTI/EXEC` 冲上 **`1.19M tx/s`**（**4.61×** Dragonfly）。
4. **深度工程教训：** 发版前捕获 100% 可复现的流水线跨核 `MSET` **撕裂读**（读者看到只写了一半的多 Key 原子写入）Bug，以及并发 `EXEC` ACL 绕过与多线程 Cluster 快路径路由回归。
5. **基准实测：** 8 物理核正面对比 Valkey 8.1.9 与 Dragonfly v1.39，并给出坦诚的架构取舍。

---

### 1. 背景原理：Shared-Nothing 引擎的四大软肋

单线程 Redis/Valkey 天然具备跨 Key 原子性，代价是撞上单核 CPU 天花板；thread-per-core 释放了多核线性扩展，却引入四个结构性挑战：

- **多核事务的 2PL 锁护航：** 在 $N = 8$ 核、每脚本 2 把分片锁下，利特尔法则直接锁死吞吐上限 $\text{Throughput} \le N / (2 \times T_{\text{hold}})$。只要持着 `s0` 空等 `s1`，或每次加解锁触发 `eventfd` + `io_uring_enter` 唤醒，峰值吞吐就会断崖下跌。
- **Hash Tag 热点槽：** Cluster 模式下 `{hot}:user_1 .. {hot}:user_100000` 全落同一个 CRC16 槽（`6093`），把 CPU 密集型 Lua 全部压在 1 个核上。
- **单 Key 扇入瓶颈：** 即便开启流水线合并，100% 读 `hotkey:1` 仍有 7/8 的连接必须跨核访问。
- **全局版本号伪冲突：** 50K Key 上的 10-Key `MGET` 与 10-Key `MSET` 实际 Key 重叠率仅 **0.2%**，但单个全局写版本号计数器（`XSHARD_EPOCH`）会导致几乎每次 `MGET` 乐观校验失败并回退独占锁。

---

### 2. 核心架构：每核 Lua、无锁 VLL、抗倾斜体系与分条事务

#### 每核独立无锁 Lua VM 与沙箱加固（`src/scripting.rs`）

| 设计维度 | Redis / Valkey | Dragonfly | Rudis（`src/scripting.rs`） |
| :--- | :--- | :--- | :--- |
| **Lua VM 归属** | 主线程 1 个全局 Lua 5.1 VM | 每核独立 VM；跨核脚本走全局协调屏障 | **每核 1 个私有 Lua 5.4 VM**（带 Lua 5.1 兼容层，没有全局 VM 锁） |
| **单核 `EVAL`** | 与所有其他命令串行排队 | 归属核本地执行 | **100% 归属核本地执行**，随物理核线性扩展 |
| **跨核 `EVAL`** | 单线程天然原子 | 跨核全局屏障 | **无护航 VLL**（`ShardTxLock` / `KeyTxLocksGuard`，**89.0K ops/s**） |
| **沙箱加固** | 基础移除 `os`/`io` | 基础沙箱 | 严格沙箱：剥离 `os`/`io`/`debug`/`dofile`/`loadfile`，强制指令与内存上限、隔离 panic |

当声明的 `KEYS[1..n]` 全落同一分片时（带 `{hash_tag}` 的 99% 场景），脚本直接操作本地 `LocalDb` 零跨核跳转。与 Redis 7+ 一致，Rudis 将 Lua 脚本的**确定性写入副作用**包装在单个 `MULTI ... EXEC` 块中复制给从节点，而非在从节点重跑脚本。

#### 无锁 `ShardTxLock` 与无护航 2-Shard Try-Lock（`src/router.rs`）

```text
客户端所在核 c  ──(若 c ∈ {s0, s1}: 零跳转!)──► Coordinator（8 核均匀分布）
                                                      │
                     1. Try-lock s0（~5 ns AtomicBool）│  彻底省掉 mailbox 唤醒！
                     2. Try-lock s1（~5 ns AtomicBool）│  若 s1 忙：立即释放 s0，
                                                      │  异步等 s1 再试拿 s0（消除护航！）
                     3. 本地跑 Lua，远程 redis.call 走 ScriptExec（8,192 次自旋）
                     4. 释放 s1, s0（~5 ns AtomicBool，FIFO 直接交接所有权）
```

- **~5 ns 无竞争快路径（`ShardTxLock`，Rudis 的每分片事务锁）：** 无竞争时仅一次 `AtomicBool` 操作（零堆分配、零 `io_uring` 唤醒）；有竞争时通过无锁原子交接进入 cancel-safe FIFO 等待队列，释放时直接交接所有权。
- **无护航 2-Shard Try-Lock：** 拿到 `s0` 但 `s1` 忙时立即释放 `s0` 再等 `s1`；4 次重试后回退严格升序加锁（`s0 < s1 < ...`），数学上保证零死锁、零饥饿。
- **8 核均匀 Coordinator 放置：** 客户端连接核在脚本涉及集合内时本地协调，否则按 `(s0 + s_last) % len` 均匀分摊至全部核心。

#### 两层自动 Hot-Slot 打散与核间再均衡

复用 `Router::slot_owners`（跨核同步的 16,384 项槽位路由表）、跨核 `MGET`/`MSET` 与无护航 VLL Lua，节点内零客户端改动、零拓扑变更治理热点槽：

```text
普通槽（99.9%）        : slot_owners[s] = shard_id        ──► 单核零开销快路径
Tier 2（吵闹邻居隔离）  : rebalance_slot_intra_node(s, id) ──► 原子搬槽到空闲核
Tier 1（单槽多核打散）  : slot_owners[s] = SUBSHARDED_SLOT ──► 绕开 {...} 整 Key 哈希打散至全部 8 核！
                                                              （同槽 Lua 走 VLL 保持原子；
                                                               不同槽依然严格返回 -CROSSSLOT）
```

- **零竞争采样：** 每核维护线程本地 `[u64; 16384]` 计数器，每 100 ms 上报热点槽。
- **Tier 1（自动 Hot-Slot Sub-Sharding）：** 单槽超 `50.0K ops/s` 且占本核 ≥50% 负载时，Shard 0 加 `ShardTxLock` 抽干该槽（完整保留 RDB 编码与毫秒 TTL），按完整原始 Key 哈希（忽略 `{...}`）打散至全部核心并原子标记为子分片状态（`SUBSHARDED_SLOT`）。
- **Tier 2（吵闹邻居核间均衡）：** 当 `max_shard >= 1.5 × avg_shard`（≥`10.0K ops/s`）时自动将最忙核的热槽迁至最闲核。由 `CONFIG GET/SET hot-slot-rebalance yes|no`（默认 `yes`）控制。

#### 每核强一致 Hot-Key 阴影缓存（`src/hot_cache.rs`）

针对单个极热 Key（`hotkey:1`），Rudis 内建 64 桶强一致阴影缓存（`CONFIG GET/SET hot-key-cache yes|no`，默认 `yes`）：

- **冷负载零开销：** 全局原子开关（`HOT_KEY_CACHE_ANY`）默认为 `false`（冷路径仅 ~0.3 ns relaxed 读取）。
- **1/64 远程 `GET` 采样：** 采样命中 16 次（约 1,024 次远程读）后晋升，直接缓存预编码好的 RESP 批量字符串（`$N\r\n<val>\r\n`）。
- **零锁 L1 读 + 线性一致：** 各核从本地 64 槽线程本地 L1 数组读取并用对应桶的原子版本号校验。`SET` 原地更新缓存并递增版本号后才返回 `+OK`；`DEL`/`INCR`/`EXPIRE`/`FLUSH`/淘汰先递增版本号清桶。晋升前记录版本号防陈旧写覆盖，且带 TTL 的 Key 绝不晋升以彻底消除惰性过期竞态。

#### Key 分条顺序锁与流水线 VLL 事务（`src/connection/tx.rs`）

- **Key 分条顺序锁（`KEY_STRIPES`）：** 最初 1,024 条，后扩展至 **65,536 条（512 KiB）**以彻底消除生日悖论哈希碰撞；每条高 16 位存活跃写计数、低 48 位存单调写版本号。互不相交的 `MGET`/`MSET` 跨全核 100% 无锁并行。
- **1,024 条 Key 级 VLL 锁（`KeyTxLocksGuard`）+ 流水线事务合并（`try_execute_tx_pipeline_squashed`）：** 配合每核缓存行对齐原子计数消除 8 核锁护航；对包含 `≥2` 个完整 `[MULTI, <GET/SET/INCRBY>, EXEC]` 的干净流水线，按升序一次性获取所有涉及 Key 条锁并将 `K` 个事务合并为 **1 次跨核 RTT** 下发（严格保持同核 FIFO 读己之写语义）。

---

### 3. 瓶颈与优化

1. **跨核原子 Lua（`12.7K` → `89.0K ops/s`，`+7.00×`）：** 对初版 Shard-0 协调器做 4 秒 `perf` 采样发现 8 核仅跑满 2.0 核且每次锁耗时 ~45 µs `eventfd` 唤醒。历经分布式 VLL（`46.2K`）→ 无锁 `ShardTxLock` + 均匀 Coordinator（`55.6K`）→ 无护航 2-Shard Try-Lock，最终达到 **`89.0K ops/s`**，领先 Dragonfly v1.39（`82.4K ops/s`）**+8.0%**；单核 Lua 保持 **`354K–378K ops/s`**（**2.19×–2.38×** Dragonfly）。
2. **80% `MGET` / 20% `MSET` 混合流水线（`50.9K` → `377K ops/s`，`+7.40×`）：** 此前流水线合并器（`src/connection/squash.rs`）对 83.2% 的混合 P=8 批次禁用了合并，叠加全局 `XSHARD_EPOCH` 伪冲突把 `MGET` 逼进 20 µs 休眠重试循环。引入 Key 分条顺序锁 + 混合流水线折叠后，p50 延迟从 `4.77 ms` 降至 **`0.50 ms`**，吞吐飙升至 **`377K ops/s`**（**1.73×** Valkey 8.1.9，**1.56×** Dragonfly v1.39）。
3. **流水线跨核 `MULTI/EXEC`（`1.19M tx/s`，`4.61×` Dragonfly）：** `perf` 显示流水线 `MULTI/EXEC` 有 **60% CPU 闲置在 `io_uring` 事件循环等待**逐事务跨核 RTT。实现流水线事务合并（`try_execute_tx_pipeline_squashed`）并修正并行执行守卫（`can_parallel`）仅在真正超出 `maxmemory` 时回退后，`32c, P=4` 达 **`696K tx/s`**（**3.22×** Dragonfly），`32c, P=16` 达 **`1.19M tx/s`**（**4.61×** Dragonfly）。

---

### 4. 深度工程教训

#### 教训 1：发版门禁拦截 100% 可复现的流水线 `MSET` 撕裂读 Bug

晋升前全量跨核原子性 E2E 门禁抓出了一个单命令测试永远测不出的严重并发 Bug：

- **根因：** 单条 `MSET` 走 `router.mset_atomic()`（受 `XShardKeyWriteGuard`——Key 分条顺序锁的写守卫保护），但流水线里的 `[MSET, PING]` 命中了 `src/connection/squash.rs` 中的写入快路径却**漏加写守卫**，导致并发 `MGET` 出现 **40%–99% 撕裂读**（约 `6,000 / 13,000` 次读到写了一半的 `MSET`）。
- **修复：** 保留 1-RTT `MSET` 流水线折叠，同时持锁至远端分片批次全部刷出完成；补充与在途 `MGET` 快照的条锁重叠检查；将 `KEY_STRIPES` 扩至 **65,536 条**（512 KiB）消灭生日悖论伪冲突，并将无锁写者计数按核分片。
- **结果：** `MSET` 与 `EXEC` 撕裂读双双从 `~6,000 / 13,000` 归零至 **`0 / 13,000`（100% 通过）**，且零性能回退。

#### 教训 2：每一条快路径都必须守住慢路径的安全与路由不变量

另外两次上线前拦截印证了同一条铁律：
- **并行 `EXEC` ACL 绕过（`src/connection/tx.rs`）：** 安全审计发现 `default` 用户配置自定义 ACL 时并行事务快路径（`can_parallel`）存在绕过风险，补加 `HAS_CUSTOM_ACL` 原子检查后在默认配置零开销下彻底封堵。
- **多线程 Cluster 快路径路由回归（`88a413d`）：** 编写 `scripts/benchmark_hot_slot.py` 跑基线时第一时间发现单端口多线程 Cluster 模式下 `GET`/`SET`/`INCREX` 与 `squash.rs` 误调了单机哈希路由而非集群感知的 `router.target_shard`，导致 7/8 连接读不到其他核写入的 Key。快路径绝不能绕开统一的路由与权限守卫。

---

### 5. 基准实测与取舍

以下基准均在 **32 物理核 Linux VM**（Server 绑 8 个独占物理核 `[8-15]`，Client 绑 `[0-7]`）上实测，历史对比 **Valkey 8.1.9**（`--io-threads 8`）与 **Dragonfly v1.39**（`--proactor_threads=8`）。下文中 `32c, P=16` 表示 32 个并发客户端连接、每批流水线深度 16。

#### 流水线跨核 `MULTI/EXEC` 事务（每事务 2 个互不相交跨核 Key，8 物理核）

| 并发 / 流水线 | Dragonfly v1.39 (tx/s) | **Rudis 0.1.0 (tx/s)** | 相对 Dragonfly 提升 |
| :--- | ---: | ---: | ---: |
| `1c, P=1` | 4.90K | **9.20K** | **1.88×** |
| `8c, P=1` | 50.0K | **124K** | **2.48×** |
| `32c, P=4` | 216K | **696K** | **3.22×** |
| `32c, P=16` | 258K | **1.19M** | **4.61×** |

#### 跨核原子 Lua 演进（P=8，2-Key `DECR+INCR`，87.5% 跨核，8 物理核）

| 阶段 / 引擎 | 吞吐 (ops/s) | 相对基线提升 |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask 协调器 | 12.7K | 1.00× |
| Rudis — 分布式 VLL（mailbox 锁） | 46.2K | 3.63× |
| Rudis — 无锁 `ShardTxLock` + 均匀 Coordinator | 55.6K | 4.37× |
| **Rudis — 无护航 2-Shard Try-Lock（最终版）** | **89.0K** | **7.00×** |
| Dragonfly v1.39（8 核） | 82.4K | — |
| Valkey 8.1.9（单核执行引擎） | 280K | — |

> 最终版 Rudis 在任意 2-Key 跨核 Lua 上领先 8 核 Dragonfly v1.39 **+8.0%**。

#### 热点槽、单热 Key 与 80/20 混合 `MGET`/`MSET` 总览（8 物理核）

下表中 `HOT-GET` 读取集中在单个 `{hot}` 槽的 Key；`NOISY-NEIGHBOR` 衡量与该热槽同核的无关槽位尾延迟；`HOT-LUA-1K` / `HOT-LUA-2K` 分别在热槽上执行单 Key / 双 Key 原子 Lua 脚本。

##### 吞吐 (ops/s)

| 压测模式 | Rudis 基线 (ops/s) | **Rudis 0.1.0 (ops/s)** | Valkey 8.1.9 (ops/s) | Dragonfly v1.39 (ops/s) | 相对 Dragonfly 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 热点槽 `GET`（`HOT-GET`，P16） | 4.10M | **3.87M** | 1.03M | 1.30M | **2.97×** |
| 热点槽单 Key Lua（`HOT-LUA-1K`，P8） | 77.1K | **371K** | 327K | 223K | **1.67×** |
| 热点槽双 Key Lua（`HOT-LUA-2K`，P8） | 64.4K | **86.5K** | 244K | 164K | 0.53× |
| 单热 Key `100% GET`（P16） | 3.29M | **4.17M** | 1.06M | 911K | **4.58×** |
| 单热 Key `95:5 GET:SET`（P16） | 3.34M | **4.01M** | 1.04M | 903K | **4.44×** |
| 混合 80/20 `MGET`/`MSET`（P8） | 50.9K | **377K** | 218K | 241K | **1.56×** |

##### 延迟 (ms)

| 压测模式（指标） | Rudis 基线 (ms) | **Rudis 0.1.0 (ms)** | Valkey 8.1.9 (ms) | Dragonfly v1.39 (ms) | 相对 Dragonfly 改善 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 热点槽 `GET`（P99，P16） | 0.49 | **0.54** | 1.71 | 4.80 | **8.9×** |
| 吵闹邻居槽（P99，P1） | 0.37 | **0.22** | 0.95 | 3.12 | **14.2×** |
| 单热 Key `100% GET`（P99，P16） | 1.74 | **0.46** | 1.59 | 5.02 | **11×** |
| 单热 Key `95:5 GET:SET`（P99，P16） | 1.71 | **0.55** | 1.63 | 5.12 | **9.3×** |
| 混合 80/20 `MGET`/`MSET`（P50，P8） | 4.77 | **0.50** | 1.14 | 0.97 | **1.94×** |

- **相对 Rudis 基线自身提升：** `HOT-LUA-1K` 提升 **+4.82×**（领先 Valkey **+13.5%**），`HOT-LUA-2K` 提升 **+34.3%**（跨 8 核严格原子），`NOISY-NEIGHBOR` P99 降低 **−40.5%**（优于 Valkey **4.3×**），混合 80/20 `MGET`/`MSET` 提升 **+7.40×**（领先 Valkey **1.73×**）。

#### 坦诚取舍

- **任意 2-Key 跨核 Lua 仍由单线程 Valkey 领跑**（`280K ops/s` vs. Rudis `89.0K ops/s`、Dragonfly `82.4K ops/s`），因为单线程无需任何核间加锁或远程执行协调；生产中尽可能用 `{hash_tag}` 将同一 Lua 脚本的 Key 共置同核，即可释放 Rudis `354K–378K ops/s` 单核快路径。
- **热 Key 阴影缓存不缓存带 TTL 的 Key**，以彻底避免读到已过期的惰性清理 Key。

#### 自行复现

```bash
cargo build --release
## 热点槽、单热 Key、跨核 Lua 与混合 MGET/MSET 压测套件
python3 scripts/benchmark_hot_slot.py
## 跨核 MSET 与 MULTI/EXEC 撕裂读 E2E 回归验证
cargo test --release --test e2e_transactions -- test_cross_shard_mget_sees_mset_and_exec_whole_e2e
```

---

*上一篇：[第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容](05-cluster-ha-and-live-autoscaling.md) | 下一篇：[第 7 篇：NVMe 分层存储与 AI KV-Cache 引擎](07-nvme-tiering-and-ai-kv-cache.md) | [系列目录](README.md)*

---

## 第 7 篇：超越内存 — Per-Shard NVMe 分层存储与 AI KV-Cache 卸载

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

过去十几年里，Redis 的典型负载高度可预测：几百万个几十字节的小 key（会话、限流计数器、排行榜），稳稳放进 DRAM。现代 AI 推理基础设施彻底打破了这个假设——运行 **vLLM + LMCache** 的集群会产生海量 **1–4 MiB 的 KV-Cache 张量块**（大模型在 prompt 预填充阶段算出的 Key-Value 注意力缓存，由 LMCache 在多台 vLLM worker 之间共享以避免重复计算），迅速打爆 GPU 显存和主机内存；而大规模特征库与会话缓存则带着庞大的冷长尾，把每个字节都死死钉在 DRAM 里会多烧 10–20 倍的硬件成本。

Rudis 不需要团队额外维护第二套存储系统。通过把 shared-nothing、thread-per-core 的 **`io_uring`** 架构（Linux 异步 I/O 环形队列接口，可在不阻塞工作线程的前提下提交和收割磁盘读写）一路延伸到 NVMe SSD（`src/tiering.rs`），每个 shard 都能通过 **`O_DIRECT`**（绕过操作系统 page cache、让用户态缓冲区直连 SSD 的文件标志）异步下沉冷数据——既不阻塞热内存请求，也不产生 4 KiB 写放大或晋升抖动。

---

### 1. 背景：为什么纯内存扛不住——以及为什么 OS Swap 更糟

看看现代云主机或物理机的硬件经济学：**每 GB DRAM 的成本大约是企业级 NVMe SSD 的 10–20 倍**，且单机内存容量上限很低；与此同时，一块 Gen4 或 Gen5 NVMe SSD 就能提供 **5–14 GB/s** 的顺序带宽与数十万随机 IOPS、微秒级延迟。

那为什么不直接靠 Linux Swap 把冷页换出到 NVMe？因为 **OS Swap 对 thread-per-core 数据库来说是灾难性的**：

1. **同步缺页中断卡死整条工作线程：** 一旦访问到被换出的内存页，整个 OS 线程都会同步阻塞在内核里等待 SSD 返回。在 thread-per-core 引擎里，卡死一条工作线程等于把复用到该核心上的**成千上万条热内存连接**全部连坐拖死。
2. **Page Cache 变相双倍占内存：** 若用普通缓冲文件 I/O 而非 `O_DIRECT` 下沉冷数据，Linux 会把这些“冷”文件块重新缓存进 OS page cache——刚刚省出来的 DRAM 转一圈又被内核吃回去。
3. **4 KiB 写放大：** `O_DIRECT` 绕过了 page cache，但要求每次读写严格按 `PAGE_SIZE = 4,096` 字节对齐。把一个 400 字节的冷值单独写进 4 KiB 磁盘块，会直接浪费 90% 的 SSD 容量与写入寿命。

Rudis 的答案是**应用层自主管控的 per-shard 异步 `io_uring` NVMe 分层存储**。

---

### 2. 架构设计：Per-Shard NVMe 分层存储（`src/tiering.rs`）

配置 `--maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，每个 shard 各自打开私有 NVMe 数据文件，并运行两个线程局部组件：负责管理本 shard 冷文件、打包页与磁盘 extent 的 **`ShardTierManager`**，以及负责追踪和去重在途异步磁盘 I/O 的 **`OpManager`**。从网络、内存到 NVMe 队列，全程 shared-nothing，零共享磁盘锁。

```text
  Shard 工作线程（1 个物理核，1 个私有 io_uring 环）
  ──────────────────────────────────────────────────────────────────────────
  热 Key GET ──► RudisFlatTable（内存）──► CompactStr ──► 立即返回
                                                         （绝不等待 NVMe！）

  冷 Key GET ──► RudisFlatTable（内存）──► TieredPointer（文件偏移 + 长度）
                        │
                        ▼ OpManager::read_page_coalesced（单飞 4 KiB 读合并）
                  非阻塞 io_uring SQE（O_DIRECT）
                        │
                        ▼ 私有 NVMe 文件
                    ├── SmallBins（4 KiB 打包页，<= 2 KiB 小值，带 "TIER" 头）
                    └── Direct Extents（多页对齐，> 2 KiB / 1–4 MiB KV-Cache 块）
                        │
                        ▼ io_uring CQE 返回（期间同核其他连接零停顿）
                  内存 < 80%？  ──► 提回内存 + 返回客户端
                  内存 >= 80%？ ──► streaming_reads：直出 socket（不提回内存！）
```

#### 2.1 `SmallBins` 与 Direct Extents

Rudis 以 `2,048` 字节（`src/tiering.rs` 中的 `SMALL_VALUE_LIMIT`）切分冷值：

- **小冷值（`<= 2 KiB`）：** 聚合进内存中的 4 KiB 暂存页（`SmallBins` 打包器内的 **`ActiveBin`**），附带 4 字节 `TIER` magic header 后一次对齐 `O_DIRECT` 刷盘，保住 SSD 空间利用率并摊薄 IOPS。
- **大冷值（`> 2 KiB`，例如 1–4 MiB KV-Cache 张量块）：** 直接作为多页对齐 extent 落盘，零额外打包拷贝。

Value 下沉到 NVMe 后，key 本身依然留在内存哈希表（`RudisFlatTable`）中，16 字节的值槽位（`RudisValue`）则从内存字符串（`CompactStr`）切换为紧凑的磁盘指针（`TieredPointer`，记录文件偏移与字节长度）。因此元数据命令（`EXISTS`、`TTL`、`EXPIRE`、`SCAN`）全程仍是纯内存操作；只有真正读值（`GET`）时才向本 shard 的 `io_uring` 环提交异步 `O_DIRECT` 读盘请求，期间当前核心照常高速处理同核所有热内存连接。`DEL`/`UNLINK` 会标记死块交由后台打洞 GC 回收，`BGSAVE` 则透明回源拉取冷值写出标准 RDB，保证备份完全可移植。

#### 2.2 `OpManager`：单飞读合并与写入背压

当数百个并发客户端同时请求落在同一个 4 KiB `SmallBins` 页中的冷 key（或同一个热点冷 key）时，朴素异步分层会对同一磁盘页发起大量重复 `O_DIRECT` 读盘，白白浪费 IOPS 和 DMA 缓冲区。

每个 shard 内置的 `OpManager`（`src/tiering.rs`）同时解决读风暴与写泛洪：

- **单飞 4 KiB 页读合并（`read_page_coalesced`）：** 按对齐页偏移（`page_start`）维护在途读表。只有首个协程提交 `io_uring` DMA 读盘（`read_exact_at`）；其余并发等待者挂载到同一等待队列，待单个完成事件（CQE）返回时直接共享引用计数缓冲区（`Rc<Vec<u8>>`）——零重复 IOPS、零重复 DMA 分配。
- **在途下沉背压（`pending_stash_bytes`）：** 实时统计在途写入 NVMe 的总字节数，单 shard 超过 `16 MiB` 时触发背压，防止后台冷降打满 `io_uring` 提交队列（SQ）或撑爆 DMA 缓冲内存。

#### 2.3 双水位防抖动与 `streaming_reads`

朴素分层存储极易陷入**晋升抖动（promotion thrashing）**：当内存停在 `maxmemory` 的 99% 时，每次冷 `GET` 把 key 提回内存，都会把内存顶破 100% 并立刻挤出另一个 key——把读负载变成一读一写的磁盘风暴。

Rudis 用两条独立水位线把“下沉”和“提回”彻底解耦：

1. **`offload_threshold_pct`（默认 `60%`）：** 全局内存越过 60% 时，后台温和启动冷降，提前留出充裕余量。
2. **`upload_threshold_pct`（默认 `80%`）：** 内存超过 80% 后，冷 `GET` 自动切为 **`streaming_reads`**——从 NVMe 读出后直接流式写入客户端 socket，**不再提回内存**。热工作集稳如磐石，冷扫描不会触发驱逐风暴。

#### 2.4 面向 1–4 MiB vLLM / LMCache 的零拷贝大值共享

在大模型推理中，长 prompt 的 KV 注意力张量计算（prefill）开销高昂。**LMCache** 通过标准 Redis `SET`/`GET` 卸载前缀 KV-Cache 块（每块 **1–4 MiB**），让多台 vLLM worker 共享已预填充的状态。

Rudis 的两项设计让 1–4 MiB 大值端到端保持高速：

1. **零拷贝大值（`CompactStr::Shared(Box<Bytes>)`）：** 超过大值共享阈值（`SHARE_MIN`）的载荷存入引用计数共享缓冲区，在 `GET`、`BGSAVE` 和复制路径上零拷贝复用，彻底消除热路径上的多 MB `memcpy` 尖刺。
2. **NVMe 直接对齐 Extent：** 当 L2 DRAM 写满时，1–4 MiB KV-Cache 块直接以多页对齐 extent 下沉到 L3 NVMe，不经过 `SmallBins` 二次打包。

---

### 3. 工程攻坚：跨核无锁全局 `maxmemory` 记账

在 shared-nothing 引擎中，`maxmemory` 是*全局*上限，但每次 `SET` 绝不可能发跨核 RPC 汇总内存。更棘手的是：入口核分配的 `Bytes` 往往在归属核释放，单个 shard 的净分配值甚至可以为**负数**。

Rudis 在 `src/tiering.rs` 中用每 shard 独占 64 字节 cache line（零伪共享）的 `CachePadded<ShardRealMem>` 原子数组解决这一问题：

```rust
pub struct ShardRealMem {
    /// 本 shard 线程累计分配减去释放的字节数（allocator::thread_net_bytes）。
    /// 当入口线程分配的内存被本线程释放时，该值可以为负。
    pub net: AtomicI64,
    /// 本 shard 哈希表内已分配但可立即复用的空洞/冗余字节；扣除后
    /// 驱逐或下沉 key 立刻腾出额度，不必干等 jemalloc 异步衰减归还。
    pub slack: AtomicI64,
}
```

每个 shard 仅在批写入与周期性维护 tick 后更新自己的 cache line。将各 shard 的 `net - slack` 求和，加上每 `100 ms` 对齐一次 jemalloc `stats.allocated` 的 `unattributed` 修正项，再减去待刷盘的 AOF 缓冲字节（`aof_buffer_bytes`），每个核心都能以 **O(1)、无锁、无漂移** 拿到全局内存视图——并且冷值一旦下沉到 NVMe，释放出的额度**立刻生效**，不必等待 jemalloc 异步归还脏页。

---

### 4. 经验总结与权衡

1. **Key 留内存、仅 Value 下沉。** 把 key 和元数据留在 `RudisFlatTable` 中，保证 `EXISTS`、`TTL`、`EXPIRE`、`SCAN` 永远不碰盘，且冷 `GET` 一次内存查找即可拿到精确 `(offset, len)`。代价是分层收益在平均 value 大小超过 ~256 B 时最显著；若全是 8 字节极小值，key 元数据本身仍会限制内存容量。
2. **读合并与防抖动比裸盘带宽更关键。** 现代 NVMe 的顺序带宽很少是瓶颈，真正拖垮尾延迟的是晋升抖动与重复 4 KiB 读盘。`OpManager` 单飞读合并与 60%/80% 双水位滞回让混合读写下的 p99 保持平稳。
3. **扣除分配器空洞可避免误驱逐风暴。** 若不计入 `slack`，jemalloc 的惰性衰减会滞后于高速下沉，导致引擎误判内存压力而过度驱逐热 key。

---

### 5. 基准测试与复现

#### 5.1 内存压力下的 NVMe 分层存储：Rudis vs. Dragonfly `v2.1`

在 32 物理核 Linux VM 上测试，服务端绑定 **4 个物理核**、`maxmemory = 1,024 MB`，写入 **350K × 4 KB key（`1.43 GB` 数据集）** 强制持续触发 NVMe 下沉与冷读（`docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`）：

| 负载（`350K × 4 KB`，4 核） | Rudis 吞吐 (K/s) | Dragonfly 吞吐 (K/s) | Rudis 带宽 (GB/s) | Dragonfly 带宽 (GB/s) | Rudis P99 (ms) | Dragonfly P99 (ms) | 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`SET`（活跃 NVMe 下沉）** | **352** | 217 | **1.39** | 0.856 | — | — | **1.63×** |
| **`GET`（分层冷读）** | **354** | 158 | **1.40** | 0.625 | **5.54** | 12.9 | **2.24×** |
| **`MIX 1:1`（混合 `SET`/`GET`）** | **414** | 146 | **1.63** | 0.578 | **7.81** | 14.3 | **2.83×** |

在混合读写压力下，Rudis 达到 **`414K ops/s`（Dragonfly v2.1 的 `2.83×`）**，同时把 `GET` p99 延迟压低了一半以上（`5.54 ms` vs. `12.9 ms`）。

#### 5.2 vLLM / LMCache KV-Cache 吞吐实测

- **4 MiB `SET` 带宽：** Rudis 达到 **`5.26 GB/s`**，对比 Valkey **`5.03 GB/s`（`1.05×`）**。
- **1 MiB KV-Cache 压测（`examples/lmcache_bench/kv_cache_bench.py`，8 并发线程）：** **`2.77 GB/s` `SET`**（p50 `1.80 ms`）、**`2.31 GB/s` `GET`**（p50 `2.39 ms`）。

生产环境 L2（RAM）+ L3（NVMe）容量规划与 Kubernetes 部署指南详见 [`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md)。

#### 本地复现

```bash
cargo build --release
## 以 1 GB 内存上限 + NVMe 分层启动 Rudis
./target/release/rudis --threads 4 --maxmemory 1024mb --tier-path /mnt/nvme/rudis
## 运行零依赖 1 MiB vLLM/LMCache KV-Cache 压测
python3 examples/lmcache_bench/kv_cache_bench.py --host 127.0.0.1 --port 6379
```

---

## 第 8 篇：全文检索、HNSW 向量图、向量量化与 `perf` 性能攻坚

*《[Rudis 内部原理](README.md)》系列第 8 篇。*

现代 AI 应用早已不再只需要简单的键值读写。Agent 流水线与 RAG 后端普遍要求**混合检索**——把精确元数据过滤（`@model:{gpt4o}`、`@price:[10 50]`）、关键词相关性排序（**BM25**，全文检索最经典的概率相关性打分公式）和**亚毫秒级向量相似度检索（HNSW**，用于近似最近邻搜索的多层近邻图）融为一体，并用**语义缓存**在昂贵的大模型推理之前拦截语义等价的 prompt。

Rudis 直接在同一个 shared-nothing、thread-per-core 二进制中用纯 Rust 实现了全文倒排索引与 HNSW / **乘积量化（PQ**，将高维向量切分为子向量并以紧凑的 8-bit 聚类中心编码替代的压缩技术）向量引擎（`src/search.rs`、`src/vector.rs`）。本篇从第一性原理讲透核心数据结构，再完整复盘如何借助 Linux `perf` 一步步把 Rudis 从基线落后优化到**四大查询负载全面反超 Dragonfly**（BM25 `24.1K QPS`、纯 HNSW KNN-10 `20.3K QPS` 且保持 **`99.2%` Recall@10**——即近似索引命中的真实 Top-10 近邻占比）、索引写入提速 **`22.2×`**、内存占用骤降 **`−69.2%`**（总 **PSS** 仅 `90.7 MB`，PSS 即 Proportional Set Size，衡量进程实际占用的物理内存）。

---

### 1. 背景：为什么纯关键词匹配与暴力向量扫描都行不通

对百万级文档逐条做子串扫描是 $O(N)$，远满足不了交互式检索；但纯关键词匹配又无法识别“用词不同、语义相同”的表达（例如 *“重置我的密码”* 与 *“我忘记登录凭证了”*）。把文本映射成稠密**嵌入向量**（64–1,536 维浮点）后，语义相似性就转化为几何距离（`COSINE`、`L2`、`IP`），但精确暴力 KNN 每次查询需要 $O(N \cdot d)$ 次浮点运算，在百万级规模下同样不可用。

另一方面，以外部 C 模块挂接检索会带来 FFI 序列化开销、全局写锁串行化以及割裂的内存管理。以下是 Rudis 原生 Rust 引擎与 RediSearch、Dragonfly Search 的架构对比：

| 设计维度 | RediSearch（C 模块） | Dragonfly Search | Rudis（`src/search.rs` + `src/vector.rs`） |
|---|---|---|---|
| **集成方式** | 外部 C 模块（`RM_*` API + 全局锁） | 原生 C++ 分片索引 | **纯 Rust 原生内置**，零 FFI / 模块边界 |
| **索引分片** | 单一全局倒排 + HNSW 索引 | 分片本地倒排 + HNSW，scatter-gather | **分片本地**倒排 + HNSW/Flat/PQ；并行 scatter-gather + Top-K 归并 |
| **向量数据类型** | `FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16` | `FLOAT32` | **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, `UINT8`** |
| **内存压缩** | 原始浮点向量 | 原始浮点向量 | 内置 **标量量化（`INT8`）+ 乘积量化（`PQVector`，8×–32× 内存压缩）** |
| **大模型语义缓存** | 外部应用层封装 | 外部封装 | **一等公民 `SEMANTIC.*` 命令族**（内置 TTL 与作用域隔离） |

---

### 2. 架构设计：倒排索引、HNSW、向量量化与语义缓存

#### 2.1 倒排索引与 BM25（`src/search.rs`）

在写入（`HSET` 或 `JSON.SET`）时，Rudis 对 `TEXT` 字段分词并更新分片本地倒排索引（`term -> 有序 DocId 倒排链`，附带词频与字段权重），查询阶段用 **BM25** 计算相关性：

- **带饱和度的词频（TF）：** 出现 5 次比 1 次更相关，但出现 500 次不会得分高 100 倍。
- **逆文档频率（IDF）：** 罕见词（`"memfd_create"`）权重远高于高频停用词（`"the"`）。
- **文档长度归一化（`dl / avgdl`）：** 10 字标题命中一次，排名高于万字长文命中一次。

`TAG` 字段构建精确标签倒排集合，`NUMERIC` 字段构建有序范围映射，用于在打分前高速预过滤候选集。

#### 2.2 HNSW 近邻图与乘积量化（`src/vector.rs`）

**HNSW（Hierarchical Navigable Small World）**把向量组织成多层近邻图，如同高维空间里的“跳表高速公路网”：

- **高层稀疏图**提供长距离快速跳跃，迅速逼近目标邻域；
- **底层（Layer 0）**包含全部节点与稠密局部连边，通过有界束搜索（beam search）在近似 $O(\log N)$ 次距离计算内找出 Top-$k$ 近邻；
- 三个核心旋钮权衡速度、召回与内存：**`M`**（每节点最大连边，默认 `16`）、**`EF_CONSTRUCTION`**（建图束宽，默认 `200`）与 **`EF_RUNTIME`**（查询束宽，默认 `10`）。

**为什么量化至关重要：** 单条 1,536 维 `FLOAT32` 向量不含图连边就占 `6,144 B`，1,000 万条即需 `61.4 GiB`。Rudis 提供三档压缩：

- **半精度（`FLOAT16` / `BFLOAT16`）：** 每维 2 字节（**2× 压缩**），几乎无损。
- **标量量化（`SQ8` / `INT8` / `UINT8`）：** 每维 1 字节（**4× 压缩**），召回损失极小。
- **乘积量化（`PQ`，由 `ProductQuantizer` / `PQVector` 实现）：** 将高维向量切分为多个子向量，并用 8-bit 编号指向最近的 k-means 聚类中心（**8×–32× 压缩**），查询时通过非对称距离查表（ADC）高速估算距离。

#### 2.3 多 Shard 并行 Scatter-Gather、混合 RRF 与 `SEMANTIC.*` 缓存

每个 shard 仅维护归属本核 key 的本地倒排与 HNSW 图——写入路径**零全局锁**。执行 `FT.SEARCH`、BM25 + KNN **倒数排名融合（`RRF`**，通过累加 `1 / (k + rank)` 融合关键词与向量两路排序）或 `SEMANTIC.*` 时，协调 shard 并行广播到全部核心，各核独立完成本地过滤与 HNSW 搜索后回传 Top-$k$ 堆归并：

```text
  Client ──► FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"
                    │
                    ▼ 协调 Shard（并行广播）
        ┌───────────┼───────────┬───────────┐
        ▼           ▼           ▼           ▼
    [Shard 0]   [Shard 1]   [Shard 2]   [Shard 3]
    TAG 预过滤   TAG 预过滤   TAG 预过滤   TAG 预过滤
    + 本地      + 本地      + 本地      + 本地
    HNSW KNN    HNSW KNN    HNSW KNN    HNSW KNN
        │           │           │           │
        └───────────┴─────┬─────┴───────────┘
                          ▼
               归并各 Shard Top-K 堆 ──► 返回客户端（p50 = 0.71 ms）
```

运行 `examples/semantic_cache/semantic_cache.py`（4 shard、503 条 64 维向量），端到端延迟达到 **`0.71 ms` p50**、**`1.77 ms` p99**。

---

### 3. `perf` 性能攻坚：从基线落后到全面反超

为保证压测客观，我们构造了 **20,000 条文档**（6 词 `TEXT` 标题 + 10 桶 10% 选择率 `TAG` + **128 维单位归一化聚类 `FLOAT32` 向量**，`M=16`、`EF_CONSTRUCTION=64`、`COSINE`），在 8 个独占物理核上运行服务端（客户端绑定在另外 8 个物理核），以 100 条查询对比精确暴力余弦检索验证 Recall@10。

基线跑分中，Rudis 的 **`99.1%` Recall@10** 远高于 Dragonfly 的 `72.9%`，但吞吐明显落后（纯 HNSW KNN-10 `2.78K` vs. `15.5K QPS`；BM25 `2.08K` vs. `16.2K QPS`），写入仅 `1.06K docs/s`，内存高达 `12.1K B/doc`。

我们拒绝盲猜，每一轮优化都直接挂上 Linux `perf`：

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

`-e task-clock:u` 在云主机上无需 root 权限、零丢样，`999 Hz` 避开与 1,000 Hz 内核时钟共振，精准定位热点 Rust 符号。

#### 阶段 1：清除隐藏的 O(N) 扫描（`155710b`）

首轮审计就揪出四个算法缺陷：向量检索（`knn_search`）每次查询都线性扫描全部 20K 条文档元数据（`DocMeta`），只为判断是否存在多块向量文档；标签过滤器（`TagFilter`）没有倒排索引、每次全表扫 20K 文档；BM25 打分（`bm25_score`）在倒排内循环重复计算 `ln()`；哈希写入（`add_hash_document`）把 512 字节二进制向量按 UTF-8 有损解码成 ~1.5 KB 乱码字符串，还把单块向量重复拷进了多向量映射表。

修复这四处——用 O(1) 计数器追踪多块字段、补建标签倒排索引（`tag_index`）、把 `idf` 和平均文档长度倒数提到循环外、改用局部选择算法（`select_nth_unstable_by`）并删掉乱码与冗余拷贝——后，`KNN-10` 立刻飙升 **`3.35×`**（`2.78K → 9.32K QPS`）、`TAG+KNN` **`5.53×`**（`1.22K → 6.74K QPS`）、`BM25` **`3.58×`**（`2.08K → 7.47K QPS`），内存下降 **`−29.7%`**。

#### 阶段 2：HNSW 内循环 — 预计算 `inv_norm` 与 `VisitedTable`（`74cd336`）

对纯 HNSW KNN-10 采样的 `perf` 显示两大热点吞掉了 **60% CPU**：

1. **SIMD 余弦距离（`cosine_distance_avx2`，`49.8%` CPU）：** 朴素余弦距离 $1 - \frac{a \cdot b}{\|a\|\|b\|}$ 每条边都要算**三次** 128 维点积加一次 `sqrt`——但节点向量 $b$ 入库后永不改变，查询向量 $a$ 在整次检索中也不变。在图节点（`HnswNode`）入库时预存向量长度倒数 `inv_norm = 1.0 / ||v||`，每条边瞬间坍缩为**单次 AVX2 FMA（256-bit SIMD 融合乘加）点积**：`1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm`（零 `sqrt`、SIMD 加载量砍掉三分之二）。
2. **图遍历中的 `HashSet<usize>`（`search_layer`，`10.1%` CPU）：** 每次查询都新建 `HashSet` 并对稠密整数节点 ID `0..N` 跑密码学 SipHash。改用线程局部**版本号标记表 `VisitedTable`**（复用的 `Vec<u32>` + 单调 `epoch` 计数器），查询间重置退化为一次整数自增（`epoch += 1`）——零堆分配、零 `memset`、零 SipHash：

```rust
struct VisitedTable {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedTable {
    fn reset(&mut self, num_nodes: usize) {
        if self.marks.len() < num_nodes { self.marks.resize(num_nodes, 0); }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 { self.marks.fill(0); self.epoch = 1; }
    }

    #[inline]
    fn visit(&mut self, id: usize) -> bool {
        let slot = &mut self.marks[id];
        if *slot == self.epoch { return false; }
        *slot = self.epoch;
        true
    }
}
```

结果：纯 HNSW KNN-10 提升 **`4.1×–5.4×`**（`11.4K–15.1K QPS`，保持 **`99.1%` Recall@10**），`TAG+KNN` 升至 `7.70K QPS`，内存降至 `8.48K B/doc`。

#### 阶段 3：全文 BM25 — **`8.86×`** 冲上 **`18.5K QPS`**（`29246bf`）

BM25 的 `perf` 火焰图把 **77% CPU** 锁定在三处：查询语法树求值（`evaluate_ast`，`47.3%`）每条倒排都要查 `HashMap<u32, DocMeta>` 元数据表只为读一个 `u32` 文档长度；Rust 默认 `std::collections::HashMap` 的 SipHash（`16.2%`）在给内部顺序 `u32` 文档 ID 做防哈希碰撞加密；字段限定查询（`QueryAst::FieldScope`，`13.7%`）每次新建第二个 `HashMap` 并重新哈希拷贝。

引入稠密文档长度数组（`doc_lens: Vec<u32>`）、将内部整数表切换为 `hashbrown` 搭配快速非加密哈希 `foldhash`，并用 `sub_scores.retain(...)` 原地过滤字段得分后，**全文 BM25** 较基线暴涨 **`8.86×`** 达到 **`18.5K QPS`**（p50 `1.47 ms`），反超 Dragonfly（`16.2K QPS`）；`Text+KNN` 升至 **`11.7K QPS`**（`8.52×`）。

#### 阶段 4：`1.49K docs/s` 悬案 — 消灭全局 `SEARCH_INDICES` 双写（`af2551f`）

尽管查询已反超，但 20K 文档索引写入仍卡在 **`1.49K docs/s`**（`13.4 s`），8 核仅跑满 ~1.5 核，内存仍高达 `8.48K B/doc`（`182 MB` PSS）。

排查写入钩子揭开了历史包袱：**双写**。早年检索迁移到分片无锁索引表（`ShardDb::search_indices`）后，`HSET`、`JSON.SET`、`DEL` 与 `FT.CREATE` 回填居然*仍然*在抢占旧版全局索引注册表（`SEARCH_INDICES`）的 `RwLock.write()`！

```text
优化前（遗留全局 RwLock 双写）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices   （FT.SEARCH 真正查询的索引）
       │
       └───────► 全局 SEARCH_INDICES RwLock.write() （把 8 核串行化成 ~1.5 核！）
                 + 额外构建一份完全没用的 20K HNSW 图（~63 MB 死内存，污染 L3/TLB）

优化后（8 Shard 全无锁并行索引）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices   （8 核满速并行索引！）
  全局 SEARCH_INDICES ──► 仅保留轻量 schema 注册表（零文档、零写锁）
```

将 `SEARCH_INDICES` 降级为纯 schema 注册表并将 `FT.INFO` / `FT.ADD` 改为分片路由后，效果立竿见影：

- **写入吞吐**暴涨 **`14.0×`**（`1.49K → 20.8K docs/s`，耗时 `0.96 s`）；
- **内存占用**骤降 **`−43.5%`**（`8.48K → 4.79K B/doc`，PSS `111 MB`）；
- **所有查询再次跃升**：少了 63 MB 死图抢占 L3 缓存，纯 HNSW KNN-10 升至 **`19.7K QPS`**，BM25 达 **`21.8K QPS`**。

#### 阶段 5：写入 `perf`、软件预取与结构体瘦身（`5d6800d`、`6ec3b2b`）

最后两轮精准打磨榨干了剩余的 CPU 与内存红利：

1. **写入与预过滤接入快速距离：** 将预计算 `inv_norm` 接入 HNSW 邻居剪枝（`prune_neighbors`，原占写入 CPU `18.8%`）与 ≤10% 低选择率的暴力预过滤（`distance_to_key_fast`）；把稳定排序 `sort_by` 换为原地 `sort_unstable_by` 并预分配候选堆（`BinaryHeap::with_capacity(ef + 2)`）。
2. **稠密 Bitset 预过滤与 `_mm_prefetch`：** 将图内过滤从每节点两次 `HashMap` 查找换为单周期稠密位图测试（`search_filtered_by_bitset`），并在 `search_layer` 内为下一个邻居向量发出 x86_64 `_mm_prefetch` 软件预取指令，提前把数据拉进 L1/L2 缓存以掩盖 L2/L3 延迟。
3. **瘦身文档与图节点结构体：** 去掉每次写入的 schema 克隆与文档元数据（`DocMeta`）里的 512 B 冗余向量拷贝，将很少用到的可选 `HashMap` 与量化字段装箱（`Box`），每文档再省 ~306 B。

---

### 4. 经验总结与权衡

1. **先采样，别臆测。** 没人会凭空猜到 `FieldScope` 吃掉 BM25 `13.7%` CPU，或 `prune_neighbors` 绕过 `inv_norm` 吃掉写入 `18.8%` CPU。10 秒一次的 `task-clock:u` 采样从不说谎。
2. **先修架构，再调 SIMD。** `inv_norm` 让 HNSW 内循环快了数倍，但删掉一把遗忘的全局 `RwLock` 直接带来 **`14.0×`** 写入飞跃，还靠更干净的 L3 缓存把所有查询一并拉高。
3. **稠密整数内循环绝不付 SipHash 或堆分配代价。** 版本号 `VisitedTable`、稠密 `doc_lens` 与 `foldhash` 把内存密集型循环变成了可预测的 L1/L2 命中。
4. **分片本地索引的权衡（`K` vs. `K/N`）：** 每个 shard 必须返回本地 `K` 条候选（而非 `K/N`）才能保证全局精确 Top-K 归并；这换来了写入随核心线性扩展与大扫描并行加速，代价是对 `< 1,000` 条极小数据集存在 ~15–30 µs 的 scatter-gather 固定开销。

---

### 5. 基准测试与复现

完整压测报告见 `docs/benchmarks/search_hnsw.md`（20K × 128 维聚类向量，8 物理核）：

**查询吞吐与延迟（20K × 128D，8 核）：**

| 查询负载 | 基线 (K QPS) | 基线 P50 (ms) | 第 4 轮 (K QPS) | Rudis 最终版 (K QPS) | Rudis P50 (ms) | Dragonfly v1.39 (K QPS) | Dragonfly P50 (ms) | 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **全文 BM25** | 2.08 | 13.9 | 21.8 | **24.1** | **1.11** | 17.0 | 1.81 | **11.6×** |
| **纯 HNSW KNN-10** | 2.78 | 10.6 | 19.7 | **20.3** | **1.27** | 17.9 | 1.70 | **7.31×** |
| **文本预过滤 KNN-10** | 1.38 | 21.2 | 15.6 | **16.4** | **1.53** | 14.4 | 2.10 | **11.9×** |
| **TAG 预过滤 KNN-10（10% 选择率）** | 1.22 | 23.6 | 11.6 | **10.5** | **2.67** | 5.46 | 5.63 | **8.60×** |

**召回率、索引写入与内存占用（20K × 128D，8 核）：**

| 指标 | Rudis 基线 | Rudis 第 4 轮 | Rudis 最终版 | Dragonfly v1.39 | 提升 |
|---|---:|---:|---:|---:|---:|
| **Recall@10（100 次查询，%）** | 99.1 | 99.3 | **99.2** | 73.5 | — |
| **索引写入速率 (K docs/s)** | 1.06 | 20.8 | **23.6** | 36.1 | **22.2×** |
| **索引写入耗时 (s)** | 18.8 | 0.96 | **0.85** | 0.55 | — |
| **单文档内存 (KB/doc)** | 12.1 | 4.79 | **3.73** | 2.63 | **−69.2%** |
| **总内存 PSS (MB)** | 251 | 111 | **90.7** | 104 | — |

Rudis 在**全部四项查询负载**上均领先 Dragonfly v1.39（BM25 `+41.5%`、纯 HNSW KNN-10 `+13.2%` 且 Recall@10 为 **`99.2%` vs. `73.5%`**、Text+KNN `+13.7%`、TAG+KNN **`1.92×`**），同时总 PSS 内存比 Dragonfly 还低 **`13.0 MB`**（`90.7 MB` vs. `104 MB`）。

#### 本地复现

```bash
cargo build --release
## 全文 BM25 + HNSW + TAG/Text 预过滤压测（docs/benchmarks/search_hnsw.md）
python3 scripts/benchmark_search_hnsw.py
## 亚毫秒级 LLM 语义缓存示例（p50 = 0.71 ms）
python3 examples/semantic_cache/semantic_cache.py
```

---

## 第 9 篇：消息与流处理 — Thread-per-Core Pub/Sub、Streams 与原生 Kafka `9092`（分块 NVMe/S3 分层）

*《[Rudis 内部原理](README.md)》系列第 9 篇。*

现代后端往往要同时维护两套有状态消息集群：用 Redis/Valkey 跑亚毫秒级 Pub/Sub 与 Streams，再额外维护一套 Kafka、Redpanda 或 Apache Iggy 承接持久化分区日志。但揭开底层看，**Rudis 跑的本就是与 Apache Iggy / Redpanda 同源的 shared-nothing、thread-per-core `monoio`（`io_uring`）运行时**（基于 Linux 异步 I/O 环形队列接口的 Rust 异步运行时）——自带 **`SO_REUSEPORT`** 入口（允许每个核心在同一端口直接 `accept` 连接，消除中心接入瓶颈）、原生流引擎（`RudisStream`）、零自旋 **`BlockHub`** 长轮询唤醒（每 shard 的异步等待注册表，用协程而非 OS 线程挂起阻塞读请求）以及 **`O_DIRECT`** NVMe 分层存储（绕过操作系统 page cache 的直通磁盘 I/O）。

本篇将 **内存 Pub/Sub（1→100 扇出 `9.27M deliv/s`，4 核 `1.88M ops/s`）**、**持久化 Pub/Sub（`645K ops/s`，`20.2 MB` ΔRSS）**、**Redis Streams（`1.41M ops/s` `XADD`）**与**原生 Kafka `9092` 网关 + Apache Iggy 风格不可变分块 NVMe/S3 分层**串成一条完整技术主线——在同配置 4 核压测中，Rudis 在 **Produce（`1.33M msgs/s`，`1.14×`）与 Fetch（`1.55M msgs/s`，`1.63×`）上双杀官方 Apache Iggy `v0.10.0`**，同时 **RSS 内存低 `5.1×–8.4×`**。

---

### 1. 背景：为什么多核消息扇出与持久化日志很难兼得

把实时消息与流日志搬进 shared-nothing 多核架构，会立刻撞上两道硬墙：

1. **跨 Shard Pub/Sub 扇出难题：** 单线程 Redis 里 `PUBLISH` 只需查一张全局订阅表。但在 $N$ 核 shared-nothing 架构中，发布者在 Shard 0，订阅者却散落在 Shard 3 和 Shard 7。若每次发布都无条件广播到全部 $N$ 核，吞吐会随核数增长崩塌；若退回全局 `RwLock<HashMap>`，又会在每次命令上引发跨核缓存行抖动。
2. **整 Key 分层不适配追加日志：** 普通 KV 的 NVMe 分层把整个 key 当作单个对象下沉。但对追加写入的 Stream 或 Kafka 分区而言，要么整条日志永远赖在内存里直到 OOM，要么下沉后下一次 `XADD`/`Produce` 就被迫把整条日志重新读回内存。

Rudis 的解法分别是**分段无锁存在位图 + 流水线合并（squash）**，以及**不可变分块 NVMe/S3 分层日志**。

---

### 2. 架构设计：Pub/Sub、Streams、Kafka `9092` 与分块分层

#### 2.1 Thread-per-Core Pub/Sub 与分片 Pub/Sub（`src/pubsub.rs`、`src/router.rs`）

每个 shard 的订阅表（线程局部的 `PubSubHub`，分别保存精确频道、通配符模式与分片频道）**100% 线程局部（`RefCell`，零锁）**。为了让发布者跳过根本没有订阅者的 shard，Rudis 维护一张极小的**分段原子存在位图（presence bitmask）**——由一组 64 位整数组成，若第 `i` 个 shard 在某哈希分段下存在活跃订阅者，则对应第 `i` 位为 `1`，发布者只需一次原子读即可跳过所有空闲核心：

```text
PUBLISH "orders:us" payload   （到达 Shard 0）
   │
   ├── 1. 对频道哈希 -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. 1 次原子读 u64: mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      假设 mask = 0b0000_1000_0001  （仅 Shard 0 和 Shard 7 有订阅者！）
   ├── 3. Shard 0 本地直接投递（Bytes 引用计数零拷贝）
   └── 4. 仅向 Shard 7 发送 SPSC 邮箱消息！
          （Shard 1–6 全程零唤醒！）
```

（跨核投递走无锁单生产者/单消费者 **SPSC 邮箱**环形队列。）对于 **Redis 7 分片 Pub/Sub（`SPUBLISH` / `SSUBSCRIBE`）**——把每个频道严格绑定到单个集群哈希槽（`CRC16(channel) % 16384`）而非全局广播——消息点对点直达**唯一归属 shard**，零位图扫描、零 `PSUBSCRIBE` 干扰。

#### 2.2 `io_uring` 上的 Redis Streams（`src/table.rs`、`src/block.rs`）

每条 Stream key 归属唯一 shard，非阻塞 `XADD`/`XRANGE`/`XACK`/`XCLAIM` 全程在归属核无锁执行。阻塞式 `XREAD BLOCK` / `XREADGROUP BLOCK` 在 **`BlockHub`**（每 shard 的长轮询等待表）注册轻量异步通知句柄后，以 Monoio 协程挂起在各自的 `io_uring` 环上（**零 OS 线程开销**）。一旦 `XADD` 写入新条目，归属 shard 在微秒级精准唤醒等待协程。

#### 2.3 原生 Kafka `9092` 网关与 Redis Stream 实时互通（`src/kafka/`）

```mermaid
flowchart LR
    KC["Kafka 客户端 (9092)<br/>Produce / Fetch / Consumer Groups"] --> KGW["Kafka 二进制网关<br/>Per-Shard SO_REUSEPORT"]
    RC["Redis 客户端 (6379)<br/>XADD / XREAD / XRANGE / XLEN"] --> RGW["RESP2/3 网关<br/>Per-Shard SO_REUSEPORT"]
    KGW -->|"__kafka:{topic}:{partition}"| SHARD["归属 Rudis Shard（单核无锁）"]
    RGW --> SHARD
    SHARD --> TAIL["热内存尾部（RudisStream）"]
    SHARD -->|"封存 >= 256 KB"| NVME["O_DIRECT NVMe 分层（ShardTierManager）"]
    NVME -->|"异步 PutObject"| S3["S3 / MinIO / R2 归档"]
    SHARD <-->|"max_wait_ms / XREAD BLOCK"| HUB["BlockHub（零自旋唤醒）"]
```

- **分区到 Shard 确定性绑定：** 每个 Kafka `(topic, partition)` 映射为 Stream key `__kafka:{topic}:{partition}`，该分区的所有 `Produce`、`Fetch`、`ListOffsets` 全部落在同一核无锁执行。
- **$O(1)$ Offset 映射：** Kafka 整数 offset（`0, 1, 2, ...`）直接映射为合法的 Redis `StreamId { ms: 0, seq: offset + 1 }`（`0-1`、`0-2`…），范围读取直接走 `BTreeMap::range`。
- **零自旋长轮询：** 带 `max_wait_ms > 0`（Kafka 协议等待新消息到达的长轮询超时参数）的 Kafka `Fetch` 直接复用 `BlockHub`，无论是 Kafka `Produce` 还是 Redis `XADD` 追加新消息都能瞬间唤醒等待中的消费者。
- **双协议实时互通与 `ConsumerGroup` 支持：** 9092 端口写入的消息可立刻在 6379 端口用 `XLEN`/`XRANGE` 读取；Kafka **`ConsumerGroup`（消费者组）**协议——负责在多个消费者之间分配分区并持久化消费进度（`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`LeaveGroup`、`OffsetCommit`、`OffsetFetch`）——把 offset 存成标准 KV key（`__kafka_offset:{group}:{topic}:{partition}`），天然继承 RDB、AOF 与主从复制。**Kafka `RecordBatch v2`**（Kafka 标准线缆与落盘二进制容器，将多条消息与帧头、起始 `base_offset` 和校验和打包在一起）编解码与 **Castagnoli `CRC32C`** 校验全部原生 Rust 实现，零外部 Kafka crate 依赖。

#### 2.4 不可变分块 NVMe 与 S3 分层（Streams / Kafka / 持久化 Pub/Sub）

借鉴 Apache Iggy 的分段日志模型，Rudis 的流引擎（`RudisStream`）将日志拆为两层：

- **热内存尾部（`entries`）：** 仅最新写入驻留 DRAM。
- **已封存冷分块（`sealed_chunks`）：** 活跃尾部达到 `stream_chunk_bytes`（默认 `256 KB`）时，排空最旧条目编码为紧凑不可变分块，经每 shard 的 NVMe 分层管理器（`ShardTierManager::stash_record`）异步写入 `io_uring` `O_DIRECT` 4 KB 对齐 extent（附 XXH3-64 校验和）。
- **透明冷读与空间回收：** Kafka `Fetch`（二分查找每个冷分块的 `first_offset`）和 Redis `XRANGE`/`XLEN` 透明拼接 NVMe 冷分块与热尾部。过期清理通过 Linux 原地打洞系统调用 `fallocate(FALLOC_FL_PUNCH_HOLE)` 回收本地磁盘块，并在开启 `--s3-snapshot-uri` 时异步触发 S3 `DELETE`。**持久化 Pub/Sub** 直接复用同一套分块 NVMe 引擎，实现低内存持久化发布。

---

### 3. 性能优化实战：`perf` 与热路径逐项攻坚

#### 3.1 Pub/Sub 流水线合并（`6740198`）

优化前，Rudis 在无订阅者 `PUBLISH` 上已达 `3.38M ops/s`，但 **1→100 扇出**仅 `2.66M deliv/s`（落后 Dragonfly 的 `6.14M`），**64ch/64sub `PUBLISH`** 仅 `394K ops/s`。

`perf record -e task-clock:u` 揪出元凶：**超过 22% CPU** 耗在跨线程 `flume` 响应通道与 `io_uring` 事件循环挂起（`IoUringDriver::inner_park`）。原来 `PUBLISH` 和 `SPUBLISH` 尚未接入 Rudis 的流水线合批层（`src/connection/squash.rs`，按目标 shard 聚合流水线命令），导致 P8/P16 流水线里的每条 `PUBLISH` 都在逐条走跨核 `flume` 往返，未能合并为单次跨核批消息（`ShardMessage::Batch`），订阅端 socket 也无法合并写入。

```text
优化前（未合并的 P8/P16 PUBLISH 流水线）：
  发布连接 ──► cmd 1 ──► Router::publish ──► flume send/await（每条唤醒一次）
          ──► cmd 2 ──► Router::publish ──► flume send/await（22% CPU 烧在 flume！）

优化后（合并进 remote_batches + BatchResponder）：
  发布连接 ──► [cmd 1..16] ──► squash.rs 按 presence_table 分组目标 shard
                           ──► 每个活跃 shard 仅 1 个 ShardMessage::Batch
                           ──► 无锁 BatchResponder + 订阅端合并为 1 次 io_uring write！
```

将 `Publish` / `Spublish` 接入 `squash.rs` 及其无锁 `BatchResponder`，并把连接 ID 与 RESP3 协议判断提至订阅者循环外后，**1→100 扇出暴涨 `3.48×` 至 `9.27M deliv/s`**（端到端 p99.9 延迟骤降 `−37.5%` 至 **`564 µs`**），**64ch/64sub `PUBLISH` 提升 `2.56×` 至 `1.01M ops/s`**，**`SPUBLISH` 提升 `2.15×` 至 `1.06M ops/s`**。

#### 3.2 Kafka `9092`、持久化 Pub/Sub 与 S3 热路径优化

在与官方 Apache Iggy `v0.10.0` 对标压测过程中，我们定位并完成了六项核心热路径优化（覆盖 Kafka 编解码、冷读、S3 归档内存以及 WAL 落盘持久性）：

| 优化项 | 指标 | 优化前 | 优化后 | 提升 |
|---|---|---:|---:|---:|
| **1. 批量时间戳缓存**（`src/kafka/mod.rs`） | Produce (K msgs/s) | 662 | **967** | **+46.0%** |
| | Produce P99 (ms) | 3.69 | **0.91** | **−75.4%** |
| **2. `pread` 文件句柄缓存 + 4 槽分块 LRU**（`tiering.rs`） | 冷 Fetch (K msgs/s) | 604 | **773** | **+28.0%** |
| | 冷 Fetch P50 (ms) | 5.51 | **4.55** | **−17.4%** |
| **3. 硬件 SSE4.2 CRC32C + 零拷贝组帧**（`protocol.rs`） | Produce (M msgs/s) | 0.966 | **1.33** | **+37.6%** |
| | Fetch (M msgs/s) | 0.956 | **1.55** | **+61.9%** |
| **4. 持久化 Pub/Sub 并行跨核扇出**（`squash.rs`） | Durable `PUBLISH` (K ops/s) | 435 | **645** | **+48.2%** |
| | Durable `PUBLISH` P99 (ms) | 8.38 | **4.51** | **−46.2%** |
| **5. 4 Worker 并行 S3 上传池**（`s3.rs`） | NVMe + S3 ΔRSS (MB) | 26.3 | **8.91** | **−66.1%** |
| | NVMe + S3 P99 (ms) | 2.92 | **2.27** | **−22.4%** |
| **6. Raw RecordBatch v2 +「WAL 即冷段」**（`log.rs`，`wal=none → write`） | Produce (M msgs/s) | 1.33 | **3.00** | **2.26×** |
| | Fetch (M msgs/s) | 1.55 | **3.63** | **2.34×** |

这些优化在 Kafka 热路径上环环相扣：

- **零拷贝解析与硬件校验：** 批量时间戳缓存消除了逐条取系统时钟的开销；每 shard 缓存 `pread()` 文件句柄（`pread` 是按显式偏移读取文件的 POSIX 系统调用，无需移动共享文件游标也无需加锁）替代了反复 `open()`/`close()`；零拷贝切片（`Bytes::slice_ref`，直接引用网络收包缓冲区而不重新分配）与硬件 **SSE4.2 `CRC32C`** 指令（`_mm_crc32_u64`）消除了逐条拷贝与软件校验瓶颈。
- **Raw `RecordBatch v2` 直通 +「WAL 即冷段」（`src/kafka/log.rs`）：** **WAL（预写日志，Write-Ahead Log）** 是磁盘上的追加式持久化日志——在 `write` 模式下通过单次向量写系统调用 `writev()`（一次把帧头与载荷合并写出，免拷贝）刷进 OS page cache（进程崩溃不丢数据，对齐 Apache Iggy 默认模式）；在 `fdatasync` 模式下每批额外执行 `fdatasync()` 强制落盘到物理 SSD（机器断电不丢数据）。Rudis 不再把每条 Kafka 消息拆包再二次编码写入分层文件，而是只做一次 `CRC32C` 校验，原地回填 8 字节 **`base_offset`**（该批次的起始分区偏移，位于帧头 `[0..8]`，恰好落在 CRC 覆盖范围 `[21..]` 之外，校验和无需重算），单次 `writev()` 写入每分片 WAL；热尾超限时直接把内存字节淘汰为 24 字节 WAL 指针（**`WalBatchRef`**，记录文件偏移与长度），**零二次写盘**；冷读直接通过 `pread()` 透传 socket；重启自动扫描恢复并截断断电撕裂尾帧。
- **主流第三方 SDK 与生产级运维能力：** 默认开箱即用的 Go Kafka SDK `franz-go v1.22.4` 零特殊参数全链路通过，涵盖 **KIP-511** `ApiVersions` 协商、**`InitProducerId`**、LZ4 压缩、**KIP-345** 静态成员（`group.instance.id` 滚动重启零 Rebalance）+ `cooperative-sticky` 优先协商，以及 Kafka 4.0 **KIP-848** 服务端协调 `ConsumerGroupHeartbeat`（API Key 68）。每分片滚动 WAL（默认 `64 MiB`）封存后自动异步归档 S3 并落盘冷段清单，支持 `retention_bytes` 无写放大 `unlink` 回收与 `KDEL` 删除墓碑（重启防复活）、单帧多分区并行跨核扇出（$O(1)$ RTT），以及不可变冷段无锁跨核直读（读热点扇出线性扩展到全核）。

---

### 4. 经验总结与权衡

1. **分段存在位图以极低误报换取零锁。** 两个不相关频道偶尔可能哈希到同一位，最多多做一次空操作检查，**绝不丢消息**（零漏报）。
2. **批合并永远胜过单条微调。** 无论是 Pub/Sub 流水线合并（`3.48×` 扇出）还是 Kafka 原地组帧（`+61.9%` Fetch），最大收益都来自跨批次摊薄系统调用、跨核唤醒与内存分配。
3. **Kafka 网关的适用边界与「WAL 即冷段」复盘：** Rudis 原生 Kafka `9092` 网关面向单节点及主从复制的 Redis+Kafka 融合场景，不追求替代数百 TB 级别的多节点 Raft/KRaft 分布式集群。初版 WAL 在 4 KB 大包持久写上曾落后 Iggy `1.47×`（`196K` vs. `288K msgs/s`），根因是同一份大包先写 WAL 又封段进 `O_DIRECT` 分层文件造成了双写放大；将 WAL 直接统一为冷段（24 字节 `WalBatchRef` + 直接 `pread`，零二次写盘）后，4 KB 持久写 Produce 直接暴涨 **`+85.6%`** 达 `364K msgs/s`（与 Iggy 持平），同时总 RSS 压低至 **`28.0 MB`**（比 Iggy 低 `9.20×`）。对于服务级或边缘侧事件总线，Rudis 已能将两套集群直接收敛为一个二进制。
4. **跨分片 `XREAD BLOCK` 的取舍：** 阻塞监听跨 shard 的多条 Stream 时，会在涉及的 shard 上各挂一个轻量等待句柄并在首次唤醒时取消其余句柄——以极小的登记开销换取独立 Stream 的全核并行吞吐。

---

### 5. 基准测试与复现

全部 4 核 Kafka、Pub/Sub 与 Streams 数据来自 `docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`（32 物理核 Linux VM，服务端绑定 4 物理核，客户端绑定独立核）；8 核扇出数据来自 `docs/benchmarks/pubsub.md`。

#### 5.1 Rudis Kafka（`9092`）vs. 官方 Apache Iggy `v0.10.0`（同口径持久性对测，4 核，4 分区）

**场景 A — 小消息（`200K × 256 B`，100 条/批，同口径 WAL 持久性对比）：**

| 引擎与模式 | Produce (M msgs/s) | Produce 带宽 (MB/s) | Produce P50 (ms) | Fetch (M msgs/s) | Fetch 带宽 (MB/s) | Fetch P50 (ms) | RSS (MB) | Fetch 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0（`wal=none`）** | 1.93 | 471 | **0.078** | 2.22 | 543 | 0.099 | 56.1 | **2.22×** |
| **Rudis 0.2.0（`wal=write`，对齐 Iggy）** | **3.00** | **732** | 0.114 | **3.63** | **886** | **0.072** | 26.8 | **3.63×** |
| **Rudis 0.2.0（`wal=fsync`，每批落盘）** | 2.58 | 631 | 0.115 | 2.91 | 710 | 0.110 | **26.6** | **2.90×** |
| **Apache Iggy `v0.10.0`（默认 WAL）** | 1.41 | 360 | — | 1.00 | 256 | — | 250 | 1.00× |

在对齐 OS 缓存 WAL 持久性（`--kafka-wal-sync write`）后，Rudis 领先 Apache Iggy `v0.10.0` **Produce `2.13×`**、**Fetch `3.63×`**，且总 RSS 低 **`9.33×`**。即便开启最严苛的每批 `fdatasync()` + 崩溃恢复（`--kafka-wal-sync fsync`），Rudis 依然以 **Produce `1.84×` / Fetch `2.90×`** 跑赢 Iggy 的默认 WAL 模式。

**场景 B — 大消息与冷盘 NVMe 回放（`60K × 4 KB` ≈ `245 MB` 原始载荷，50 条/批）：**

| 引擎与模式 | Produce (K msgs/s) | Produce 带宽 (GB/s) | Produce P50 (ms) | 冷 Fetch (K msgs/s) | Fetch 带宽 (GB/s) | Fetch P50 (ms) | RSS (MB) | Fetch 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0（`wal=none`）** | 275 | 1.07 | **0.287** | 367 | 1.43 | 0.268 | 67.7 | **1.29×** |
| **Rudis 0.2.0（`wal=write`，零拷贝 WAL 即冷段）** | **398** | **1.55** | 0.417 | **601** | **2.35** | **0.255** | **30.8** | **2.11×** |
| **Apache Iggy `v0.10.0`（默认 WAL）** | 343 | 1.40 | — | 285 | 1.17 | — | 209 | 1.00× |

结合零拷贝 `Bytes::try_into_mut()` 原地回填 `base_offset` 与「WAL 即冷段」消除双写后，Rudis 在 4 KB 持久写 Produce 上**反超 Apache Iggy `v0.10.0` `1.16×`（`398K` vs. `343K msgs/s`）**，冷盘 Fetch 领先 **`2.11×`（`2.35` vs. `1.17 GB/s`）**，且 245 MB 全量数据仅占 **`30.8 MB` RSS（内存低 `6.79×`）**！

开启 S3 归档（`nvme_plus_s3_4_workers`）后，Rudis 仍维持 **`439K msgs/s`**（p50 `0.66 ms`、p99 `2.27 ms`），并发上传 424 个分块（`62.4 MB`）且 `ΔRSS` 仅 **`8.91 MB`**。

#### 5.2 内存 Pub/Sub、持久化 Pub/Sub 与 Streams（4 核，64 频道/流，128 B）

| 负载与指标（`memtier` `-t 4 -c 16 -P 16`） | Rudis 0.1.0 | Valkey 9.2 | Dragonfly v2.1 | 提升（对比 Valkey） |
|---|---:|---:|---:|---:|
| **内存 `PUBLISH` (M ops/s)** | **1.88** | 1.20 | 1.72 | **1.57×** |
| **内存 `PUBLISH` P99 (ms)** | **1.15** | 2.13 | 1.34 | **−46.0%** |
| **持久化 `PUBLISH` (K ops/s)** | **645** | 不支持 | 不支持 | — |
| **持久化 `PUBLISH` P99 (ms)** | **4.51** | 不支持 | 不支持 | — |
| **持久化 `PUBLISH` ΔRSS (MB)** | **20.2** | 不支持 | 不支持 | — |
| **Stream `XADD` (K ops/s)** | **983** | 488 | 943 | **2.01×** |
| **Stream `XADD` ΔRSS (MB)** | — | 434 | 830 | — |

持久化 `PUBLISH` 在 6 秒内将 **3.87M 条消息**落盘 NVMe，仅消耗 **`20.2 MB` ΔRSS**——内存比 Valkey `XADD` 低 **`21.5×`**，比 Dragonfly `XADD` 低 **`41.2×`**。

#### 5.3 8 核 Pub/Sub 扇出与 Streams（`docs/benchmarks/pubsub.md`、`subsystems.md`）

| 负载（8 物理核） | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | 提升（对比 Valkey） |
|---|---:|---:|---:|---:|
| **无订阅者 `PUBLISH`，P16 (M ops/s)** | **3.55** | 0.854 | 1.82 | **4.16×** |
| **1→100 扇出，P8 (K ops/s)** | **104** | 34.9 | 63.1 | **2.98×** |
| **1→100 扇出投递，P8 (M deliv/s)** | **9.27** | 3.10 | 6.25 | **2.99×** |
| **1→100 端到端 P99.9 延迟 (ms)** | **0.564** | 0.961 | 1.07 | **−41.3%** |
| **64ch/64sub `PUBLISH`，P16 (M ops/s)** | **1.01** | 0.558 | 0.481 | **1.81×** |
| **64ch/64sub `SPUBLISH`，P16 (M ops/s)** | **1.06** | 0.567 | 0.513 | **1.87×** |
| **Streams `XADD`，P16 (M ops/s)** | **1.41** | 0.322 | 1.13 | **4.38×** |
| **Streams `XREAD`，P16 (M ops/s)** | **0.894** | 0.189 | 0.250 | **4.73×** |

#### 本地复现

```bash
cargo build --release --example kafka_bench
## 启动 Rudis：Redis (6379) + Kafka (9092) + 同口径 WAL 持久性 + NVMe 分块分层
./target/release/rudis --threads 4 --kafka-port 9092 --kafka-wal-sync write --dir /mnt/nvme/rudis --aof false
## 运行原生 Rust Kafka Produce + Fetch 压测（4 分区 x 500 批 x 100 条 x 256 B）
./target/release/examples/kafka_bench 127.0.0.1:9092 4 500 100 256
## 运行 4 KB 冷盘 NVMe 回放压测（约 245 MB 原始载荷）
./target/release/examples/kafka_bench 127.0.0.1:9092 4 300 50 4096
## 运行 Pub/Sub 扇出压测
python3 scripts/benchmark_pubsub.py
```

---

## 第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈

*《[Rudis 内部原理](README.md)》系列第 10 篇。*

大多数内存数据库默认自带保守的单核配置（`maxmemory 0`、不绑核、不感知 NUMA、没有内置自监控），默认假设背后有一支专职 SRE 团队逐台调优。在现代多路 Linux 虚拟机或 Kubernetes Pod 上，这种假设会在两个阶段失效：

1. **Day-0 启动误配：** 把两个分片线程绑到同一物理核的 **SMT**（Simultaneous Multithreading，同步多线程/超线程，即两个逻辑核共享同一物理核的执行单元）兄弟线程上会让吞吐腰斩；把 Shard 0 盲绑到网卡 **IRQ**（硬件中断）核上会拉爆长尾延迟；忽略 Linux **cgroup v2** 的 `memory.max`（Docker/Kubernetes 施加的容器内存上限）会导致容器静默 OOM Kill。
2. **Day-2 云上灰故障：** 进程活着、`/healthz` 返回 `200 OK`，但一个卡死的 Replica 输出缓冲区正在把主节点拖向 OOM，或者同宿主机吵闹邻居抢走了单个分片 30% 的 CPU，又或者云盘抖动把 `fsync`（将数据刷入物理磁盘的系统调用）拖慢到 200 ms。

Rudis 直接在二进制中内嵌了一套**自动驾驶式运维层**——涵盖启动期硬件自动配置（`src/autoconfig.rs`，在拉起分片前探测宿主机与容器拓扑）、内置 `TS.*` 自监控（`src/timeseries.rs`，内置时序存储引擎）、闭环 `AUTOTUNE`（`src/autotune.rs`，后台自调优控制器）、零热路径开销慢查询根因诊断（`src/slowlog.rs`，慢命令记录与根因分类器），以及三大零配置云上灰故障保护机制。

---

### 1. 架构：从设计上保证零热路径开销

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

### 2. 启动期硬件自动配置（`src/autoconfig.rs`）

Rudis 默认开启 `--auto-configure`，由 `src/autoconfig.rs` 在拉起分片线程前自动探测宿主机与容器硬件拓扑，生成 `AutoConfigPlan`（最终的绑核、NUMA 与内存预算方案）：

| 探测维度 | 数据来源 | 自动动作 |
|---|---|---|
| **物理核 vs. SMT 超线程** | `/sys/devices/system/cpu/` + `sched_getaffinity` | 去重 SMT 兄弟线程，严格将每个分片绑到独立物理核，绝不让两个分片共享同一物理核。 |
| **NUMA 亲和性** | NUMA 节点拓扑掩码 | 单 **NUMA**（Non-Uniform Memory Access，多路服务器中跨 CPU 节点访存比本地内存更慢）节点物理核充足时优先全部留在同一节点，并为每个分片设置 `MPOL_PREFERRED`（优先分配本地节点内存、不足时安全回退的 Linux 内存策略）。 |
| **网卡 IRQ 核预留** | `/proc/interrupts` | 识别硬件/网卡中断最繁忙的核心并预留给 OS 与 SoftIRQ（内核延迟网络包处理），不再盲目把 Shard 0 绑到 CPU 0。 |
| **容器 cgroup 限额** | cgroup v1 & v2（`cpu.max`、`memory.max`） | 计算 `effective_memory = min(host_ram, cgroup_ram)`，自动预留 OS 页缓存、分配器碎片与无 `fork()` CoW 余量后推导安全 `maxmemory`。 |
| **内核网络与句柄限制** | `/proc/sys/net/core/somaxconn`、`RLIMIT_NOFILE` | 启用 `SO_INCOMING_CPU`（将每条连接路由到已接收其网络包的同一 CPU 核）、自动匹配 TCP backlog，对不安全的 `--threads`/`--maxmemory` 组合告警或修正，同时始终尊重用户显式合法参数。 |

---

### 3. 内置 `TS.*` 自监控、闭环 `AUTOTUNE` 与零开销根因诊断

#### 3.1 内置 `TS.*` 自监控指标（`src/timeseries.rs`）
运维人员不应为了查一句*“10 分钟前缓存命中率怎么掉的”*就必须先搭一套 Prometheus + Grafana。Shard 0 每秒后台心跳会把 **10 项核心实时指标**（`rudis:metrics:ops_per_sec`、`mem_pressure_pct`、`evicted_per_sec`、`hit_ratio_pct`、`connected_clients`、`slowlog_delta`、`repl_max_obuf_pct`、`repl_max_ack_lag_s` 等）写入标准 RedisTimeSeries 键（支持 `TS.GET`、`TS.RANGE`、`TS.MGET`、`TS.MRANGE`、`TS.QUERYINDEX source=rudis`），并同步暴露到 Prometheus `/metrics`。

#### 3.2 闭环 `AUTOTUNE`（`src/autotune.rs`）
`AUTOTUNE` 提供四档安全模式——`off | observe | suggest | auto`（默认 `observe`），内置迟滞判断、**30 s 冷却期**、吞吐/延迟劣化自动回滚以及完整审计日志（`AUTOTUNE HISTORY`）。

在 `auto` 模式下，可安全动态调节五类运行时参数：
- **`hot-key-cache` 与 `hot-slot-rebalance`：** 仅在持续热点倾斜时自动介入。
- **`cross-shard-spin`：** 依据跨分片流量动态调整邮箱自旋阈值。
- **`string-compression`：** 当内存压力达到 `maxmemory` 的 **`>= 80%`** 时自动开启自适应 LZF 压缩。
- **`tiered-offload-threshold`：** 随内存水位自动调整 NVMe 溢出积极度。

#### 3.3 零开销 `AUTOTUNE DIAGNOSE` 与 `AUTOTUNE REPORT`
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

### 4. 三大零配置云上灰故障自愈保护

以下三大精准保护机制全部挂载在 Shard 0 的 1 秒后台心跳中，热路径零开销：

#### 4.1 慢副本背压 → 自动保主（Protect-Master）
- **遥测：** `ReplicationHub::replica_health_snapshot()`（复制中枢中汇总各在线副本健康状态的接口）采样最慢在线副本的 `obuf_pct`（相对 `client-output-buffer-limit replica` 的输出缓冲区占比）与 `ack_lag_secs`，导出 `rudis:metrics:repl_max_obuf_pct` 与 `rudis:metrics:repl_max_ack_lag_s`。
- **告警（`SLOW_REPLICA`）：** 连续 **5 秒**满足 `obuf_pct >= 75%` 或（`ack_lag >= 10 s` 且 `obuf >= 1 MiB`）时触发。
- **保护动作：** 主节点内存健康（`< 85%`）时仅告警、绝不误踢副本；一旦主节点内存达到 **`>= 85%`** 且最慢副本连续 **3 秒**积压（`obuf_pct >= 70%` 或 `obuf >= 16 MiB && ack_lag >= 5 s`），Rudis 仅断开**那一个最慢副本**（带 **30 s 冷却期**），立即释放输出缓冲区，同时保持所有健康副本在线。

#### 4.2 单核云宿主机 CPU Steal → 动态核避让
**CPU Steal** 指云主机虚拟 CPU 因宿主机 Hypervisor 将物理核调度给其他租户虚拟机而被迫等待的时间比例。在 thread-per-core 引擎中，单个吵闹邻居核心会直接打爆某一个分片的 p99 延迟，而其他分片依然空闲。
- **遥测：** 每个分片启动时注册 Linux 内核 `tid`（线程 ID）与绑定核；`AUTOTUNE` 每秒解析 `/proc/stat` 中各核 `steal` jiffies（耗时约 5 µs）并导出 `rudis_autotune_cpu_max_steal_pct`。
- **告警与避让（`NOISY_NEIGHBOR_CORE`）：** 连续 **5 s** `steal >= 15%` 时输出带精确 `shard_id` 与 `cpu_id` 的告警；达到 **`>= 20%` 持续 5 s** 时，若 Rudis 允许的 `cpuset` 内存在未分配的干净空闲核（排除 IRQ 预留核与其他分片占用核，且 `steal <= 5%`、至少干净 10%），则通过 `sched_setaffinity(2)`（将线程重新绑定到指定 CPU 核的 Linux 系统调用）仅迁移该分片，并启用 **60 s 防乒乓冷却**。

#### 4.3 慢磁盘 / AOF `fsync` 与 IO PSI → 自动降级
**Linux PSI**（Pressure Stall Information，通过 `/proc/pressure/io` 暴露）用于衡量任务因等待磁盘 I/O 而停顿的时间占比。
- **遥测：** 采集 `src/aof.rs`（Rudis 的 AOF 持久化日志写入模块）中 `file.sync_data()` 峰值耗时（`take_max_aof_fsync_ms`）与 Linux `/proc/pressure/io`（`some avg10` IO PSI）。
- **保护动作（`SLOW_DISK_IO`）：** 连续 **3 秒**满足 `aof_fsync >= 100 ms` 或 `IO PSI >= 20%` 时，触发 `SLOW_DISK_IO` 告警并自动开启 `CONFIG SET no-appendfsync-on-rewrite yes`，在 AOF 重写期间保护前台 p99 延迟。

三类灰故障指标均已预接入 `deploy/monitoring/prometheus-alerts.yaml`、Helm `PrometheusRule` 与 `deploy/monitoring/grafana-dashboard.json` 的 11–12 号面板。

---

### 5. 实测数据

#### 自适应 LZF 字符串压缩（`100,000 × ~1 KiB` 真实 JSON，4 线程，Release 构建）

| 模式 | `used_memory` (MiB) | RSS (MiB) | `SET 100K` (s) | `GET 10K` (ms) | 提升 |
|---|---:|---:|---:|---:|---|
| `string-compression no`（默认） | 106 | 134 | 0.721 | 46.2 | 基线 |
| `string-compression yes`（`auto` `>= 80%` RAM 触发） | **20.3** | **47.8** | 0.810 | 49.9 | **内存 −80.8%，RSS −64.4%** |

#### 灰故障自愈验证（Release 集群实测）

| 保护机制 | 注入故障 | 自动动作 | 响应耗时 (s) |
|---|---|---|---:|
| **慢副本保主** | 健康 + 卡死 TCP 副本，主节点内存 `>= 85%` | 仅断开慢副本；健康副本零影响 | **0.20–0.40** |
| **单核 CPU Steal 避让** | 单分片 `>= 20%` steal，存在干净空闲核 | 通过 `sched_setaffinity(2)` 迁核（60 s 冷却） | **5.0** |
| **慢磁盘自动降级** | `aof_fsync >= 100 ms` 或 IO PSI `>= 20%` | 触发 `SLOW_DISK_IO`；开启 `no-appendfsync-on-rewrite yes` | **3.0** |

---

### 6. 权衡取舍、局限与复现方式

- **自适应 LZF 的 CPU 代价：** 开启 `string-compression yes` 会对可压缩负载的 `SET`/`GET` 增加约 **8–12% CPU** 开销——在内存吃紧（`>= 80%`）时性价比极高，内存充裕时则无需常开。
- **CPU Steal 迁核前提：** 动态核避让依赖 `cpuset` 内存在未分配的干净空闲核；若所有允许的核心均已被分片占满，Rudis 仅告警而不会抢占其他分片的核心。
- **慢磁盘持久性权衡：** 自动开启 `no-appendfsync-on-rewrite yes` 会略微放宽慢盘 AOF 重写期间的宕机持久性窗口，以换取前台 p99 延迟可控。

```bash
cargo build --release
## 验证三大灰故障自愈保护（单元测试 + 真实复制 E2E）
cargo test --lib test_slow_replica_alert_and_master_protection
cargo test --lib test_noisy_neighbor_steal_alert_and_core_avoidance
cargo test --lib test_slow_disk_io_alert_and_auto_degradation
cargo test --test e2e_replication test_slow_replica_protect_master_keeps_healthy_replica_e2e -- --exact
```

---

*上一篇：[第 9 篇：Pub/Sub、Streams 与原生 Kafka 网关](09-pubsub-streams-and-kafka-gateway.md) | 下一篇：[第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验](11-cloud-native-s3-k8s-operator-and-dx.md) | [系列目录](README.md)*

---

## 第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验

*《[Rudis 内部原理](README.md)》系列第 11 篇。*

再快的存储引擎，如果本机难跑、云上难备、K8s 难管，也很难进入真实生产。但数据库周边的云原生生态往往容易走向臃肿：为了写个对象存储备份往 `monoio`（基于 Linux `io_uring` 的 thread-per-core Rust 异步运行时）引擎里塞进 400 个 crate 的 AWS SDK（外加第二套 `tokio` 工作窃取异步运行时）、维护十几个 **CRD**（Custom Resource Definition，Kubernetes 自定义资源定义）的重型 Operator，或者让新开发者在执行第一条 `SET` 前先手工拼 Docker、Prometheus 和 **seccomp**（容器用于限制系统调用的 Linux 内核过滤器）配置。

本篇拆解让 Rudis 开箱即用、贴近云原生的三块核心能力：

1. **零依赖 AWS SigV4 S3 客户端（`src/s3.rs`）：** Rudis 内置的对象存储客户端，统一 **RDB**（Redis 二进制时间点快照）冷启动恢复/备份与 Kafka/Stream 冷分块归档和保留期 GC。
2. **极简 Rudis Kubernetes Operator（`deploy/k8s/operator/`）：** 轻量级 Go 控制器，借鉴 Dragonfly Operator 的单 CRD 极简体验，适配标准 `INFO replication` 与最高偏移量 `REPLICAOF` 故障切换。
3. **一键开发者体验（`src/doctor.rs`、`docker-compose.dev.yml`、`deploy/homebrew/rudis.rb`）：** 内置诊断 CLI，涵盖主机体检、自动脱敏诊断包与全栈本地开发环境。

---

### 1. 架构：一套 S3 层、一个 CRD、一条本地启动命令

```mermaid
flowchart LR
    K8S["Rudis K8s Operator (Go)<br/>单 CRD: kind: Rudis"] -->|协调 Pod 与 REPLICAOF| PODS["Rudis Pods (6379 + 9092 + 9121)<br/>io_uring Seccomp 配置"]
    PODS -->|冷启动恢复与异步 BGSAVE| S3["零依赖 SigV4 S3 客户端 (src/s3.rs)<br/>4 并发上传池 · ring + rustls"]
    PODS -->|封存分块与保留期 GC| S3
    S3 -->|系统 CA HTTPS / HTTP| OBJ["AWS S3 / Cloudflare R2 / MinIO"]
    DEV["开发者本机<br/>rudis doctor · support-bundle · compose"] --> PODS
```

三块能力遵循同一原则：**零冗余运行时依赖、最小化运维活动部件**。

---

### 2. 零依赖 AWS SigV4 S3 客户端（`src/s3.rs`）

#### 为什么不引入 `aws-sdk-s3`
Rudis 已经为 TLS 1.3 链接了 `ring` 与 `rustls`，并在分片线程运行 `monoio`（`io_uring`）运行时。引入 `aws-sdk-s3` 会额外拖入 `tokio`、`hyper` 与数百个传递依赖，拉长编译时间并增加阻塞分片循环的风险。因此，`src/s3.rs`（Rudis 内置的对象存储客户端）直接基于 `ring` 与 `rustls` 实现了 **约 720 行纯 Rust HTTP/1.1 + HTTPS S3 客户端**，使用 **AWS SigV4**（AWS Signature Version 4，AWS S3、Cloudflare R2 与 MinIO 通用的 HMAC-SHA256 请求签名规范）：

- **系统 CA 根证书加载（`load_system_root_certs`）：** 自动读取 `/etc/ssl/certs/ca-certificates.crt`、`/etc/pki/tls/certs/ca-bundle.crt`、`/etc/ssl/cert.pem` 或 `/etc/ssl/ca-bundle.pem` 以支持 AWS S3、Cloudflare R2 与 GCS S3 兼容 HTTPS 端点，同时支持本地 MinIO 明文 HTTP。
- **单个参数打通全链路（`--s3-snapshot-uri s3://bucket/prefix`）：**
  1. **RDB 冷启动恢复（`restore_rdb_if_missing`）：** 空卷新 Pod 启动时，在对外开放端口前原子下载 `{prefix}/rdb/latest.rdb`（通过 `.rdb.s3tmp` 原子重命名）。
  2. **异步 RDB 备份（`upload_rdb_async`）：** `SAVE`/`BGSAVE` 完成后由独立后台线程上传，零阻塞分片事件循环。
  3. **冷 Stream/Kafka 分块归档与保留期 GC（`enqueue_chunk_upload`、`enqueue_chunk_delete`、`get_chunk_from_s3`）：** 封存的 256 KB NVMe 分块通过有界队列（`flume::bounded(2048)`）非阻塞入队上传至 `{prefix}/kafka/{stream}/{offset:020}.seg`；过期分块异步入队 `DELETE`；本地 NVMe 缓存缺失时冷读自动回源 S3。

#### 4-Worker 并行上传池将 S3 归档 ΔRSS 压降 −66.1%
初版 S3 上传仅使用单条后台线程。在持续 Kafka/Stream 写入压测下（**424 个封存分块 / 62.4 MB**），单条 HTTP/1.1 线程消化速度追不上 4 个分片封存分块的速度，导致待上传的 `Vec<u8>` 在内存中积压（`ΔRSS = 26.3 MB`）。

改为共享有界队列的 **4-Worker 并行上传池**（`rudis-s3-<port>-0..3`）后，分块随封随传，服务端 **ΔRSS 直降 −66.1%**，写入 P99 延迟同步下降 **−22.4%**：

| S3 归档模式（424 分块 / 62.4 MB） | ΔRSS (MB) | 写入 P99 (ms) | 提升 |
|---|---:|---:|---|
| 单线程上传 | 26.3 | 2.92 | 基线 |
| **4-Worker 并行上传池** | **8.91** | **2.27** | **ΔRSS −66.1%，P99 −22.4%** |

---

### 3. 极简 Rudis Kubernetes Operator（`deploy/k8s/operator/`）

**Kubernetes Operator** 是运行在集群内的控制器，通过持续执行**协调循环（reconciliation loop）**观察实际 Pod 状态并下发指令，直到集群收敛到你声明的 YAML 期望状态。许多 Redis Operator 暴露十余个 CRD 且依赖独立 Sentinel 集群。我们借鉴 **Dragonfly Operator 的单 CRD 极简体验**（`rudis.io/v1alpha1`、`kind: Rudis`、简写 `rd`），并将协调器（`internal/controller/reconciler.go`，Go 协调循环核心）适配到 Rudis 的标准协议与启动参数：

| 对比维度 | Dragonfly Operator | Rudis Operator |
|---|---|---|
| **CRD** | `dragonflydb.io/v1alpha1` `Dragonfly` | `rudis.io/v1alpha1` `Rudis`（`rd`） |
| **容器启动参数** | `--alsologtostderr`、`--proactor_threads`、`--admin_port` | `--port 6379`、`--threads`、`--maxmemory`、`--kafka-port`、`--s3-snapshot-uri` |
| **主从切换与拓扑** | Dragonfly `REPLICAOF` + `DFLYCLUSTER` | 标准 `INFO replication`、`REPLICAOF <master> 6379`、`REPLICAOF NO ONE` |
| **快照与分层** | `DFLY LOAD` / S3 | `--s3-snapshot-uri s3://...`（RDB 冷启动恢复 + 冷分块归档） |
| **Linux `io_uring`** | 默认 seccomp | `seccompProfile: Unconfined` 或 `deploy/seccomp/rudis-io-uring.json` |

#### 最高复制偏移量选主（`PlanTopology`）
每次 Reconcile 循环中，`PlanTopology`（`reconciler.go` 中的主从选主规划器）通过 `SendRESP`（极简原生 **RESP**——Redis 序列化线协议——客户端辅助函数）向就绪 Pod 发送 `INFO replication` 并解析 `role`、`master_host` 与 `slave_repl_offset`：
1. 若已存在就绪的 `master`，保持其为主节点，并向所有尚未指向它的就绪 Pod 下发 `REPLICAOF <master-ip> 6379`。
2. 若当前无就绪 `master`，选举 **`slave_repl_offset` 最高**的就绪副本（同偏移量按 Pod 名称字典序确定性决胜），下发 `REPLICAOF NO ONE` 升主，将其余副本指向新主 IP，并更新 Pod 的 `role=master|replica` 标签让 Kubernetes Service 立即切流。

```yaml
apiVersion: rudis.io/v1alpha1
kind: Rudis
metadata:
  name: rudis-sample
spec:
  image: ghcr.io/warrenzhu25/rudis:latest
  replicas: 3
  threads: 4
  maxmemory: 2gb
  kafkaPort: 9092
  s3SnapshotUri: s3://rudis-backups/prod
  seccompProfile: Unconfined
```

---

### 4. 一键开发者体验

#### `rudis doctor` 与 `rudis support-bundle`（`src/doctor.rs`）
这两个子命令实现在 `src/doctor.rs`（Rudis 内置诊断工具模块）中：
- **`rudis doctor [--addr host:port] [--no-connect]`：** 1 秒完成主机与在线实例体检——检查平台/CPU 核数、Linux `io_uring` 是否可用（若被容器 seccomp 拦截则直接给出 `--security-opt seccomp=./deploy/seccomp/rudis-io-uring.json` 提示）、`RLIMIT_NOFILE`（进程最大文件句柄上限，建议 `>= 10,000`）、`vm.overcommit_memory`（Linux 虚拟内存分配策略）、**透明大页（THP）**（容易引发内存延迟毛刺的内核大页合并机制），以及在线 `PING`、`INFO` 与 `SLOWLOG LEN`。
- **`rudis support-bundle [--addr host:port] [-o file]`：** 一键收集主机信息、`INFO ALL`、`SLOWLOG GET 20`、`LATENCY LATEST` 与 `CONFIG GET *` 到单个可分享诊断文件，并在落盘前自动将敏感字段（`requirepass`、`masterauth`、`tls-key-file-pass`、`s3-snapshot-uri`）脱敏为 `<REDACTED>`。

#### `docker-compose.dev.yml` 与 Homebrew（`deploy/homebrew/rudis.rb`）
- **一条命令拉起全栈本地环境：** `docker compose -f docker-compose.dev.yml up --build` 同时启动 Rudis（`6379` RESP + `9092` Kafka + `9121` Prometheus `/metrics`，预载 `deploy/seccomp/rudis-io-uring.json`）、MinIO S3（自动创建 `rudis` 桶）、Prometheus 与预装仪表盘的 Grafana。
- **macOS / Linux Homebrew：** `brew tap warrenzhu25/tap && brew install rudis` 安装二进制及后台服务（开放 `6379`/`9092`/`9121`），安装校验直接运行 `rudis doctor --no-connect`。

---

### 5. 权衡取舍、局限与复现方式

- **极简 S3 客户端边界：** `src/s3.rs` 有意只实现单段 SigV4 `PUT`/`GET`/`DELETE`（每请求 `Connection: close`），不包含分片上传或 STS AssumeRole 临时凭证刷新；超大 RDB 或 IRSA/OIDC 短期凭证场景建议控制单快照体积或通过 sidecar 刷新环境变量。
- **Operator 拓扑范围：** 初版 `rudis.io/v1alpha1` Operator 聚焦主从高可用 **StatefulSet**（为有状态 Pod 提供稳定网络名与持久卷的 Kubernetes 控制器，对标 Dragonfly Operator 核心模型）；多分片 Redis Cluster 在线扩缩容可直接使用 Rudis 原生 `CLUSTER MIGRATION` 与 Helm Chart。

```bash
## 1. 主机体检与 S3 / doctor 单元测试
cargo run --release -- doctor --no-connect
cargo test --lib s3::tests
cargo test --lib doctor::tests

## 2. Rudis K8s Operator 协调器单元测试
(cd deploy/k8s/operator && go test ./...)

## 3. 一键本地开发全家桶（Rudis + MinIO + Prometheus + Grafana）
docker compose -f docker-compose.dev.yml up --build
```

---

*上一篇：[第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈](10-autotune-and-gray-failure-self-healing.md) | 下一篇：[第 12 篇：测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md) | [系列目录](README.md)*

---

## 第 12 篇：测试、混沌工程与工程纪律

*《[Rudis 内部原理](README.md)》系列第 12 篇。*

任何内存数据库都能跑出一张好看的 5 秒 `memtier_benchmark`（开源 Redis/Memcached 压测工具）截图。数据库工程真正难的部分，是赢得凌晨三点被托付生产的底气：证明 `kill -9` 绝不丢一条 `WAIT 1` 已确认写入，证明原子槽迁移或级联换主后副本绝不静默分叉，证明恶意 **RESP**（Redis 序列化线协议）报文不会让分片 panic 或 OOM，以及证明一次常规重构没有悄悄把 `GET` CPU 耗时拖慢 8%。

本篇拆解 Rudis 的 **5 层验证金字塔**、**8 场景实时集群混沌工程套件**、从上游 commit 挖掘与 CI 中沉淀的**深层可靠性教训**、`staging` → `ci_nightly.sh` → `main` 晋级流水线，以及我们如何将本地全量 CI 从 **85 min 压缩到 16–20 min**、将多架构发版从 **86.8 min 压缩到 6.53 min**。

---

### 1. 为什么测试 `io_uring` Thread-per-Core 数据库格外困难

传统单线程 Redis 在测试上有个天然优势：确定性。所有命令在同一事件循环上按到达顺序串行执行到底。一旦转向基于 Linux `io_uring` 的无共享 thread-per-core 引擎，普通单元测试根本看不见的四类缺陷便会浮现：

1. **线协议与真实客户端 SDK 边界：** 生产客户端同时使用 **RESP2 与 RESP3**（Redis TCP 线协议的第 2/3 版；RESP3 原生支持 Map、Set 与带类型 Null）、激进 pipeline 批处理、缓存集群拓扑并运行 Sentinel 状态机。
2. **跨分片并发与时序竞态：** Key 按核分区，多键命令、节点内热槽均衡与集群迁移在无全局锁的情况下经由分片邮箱流转。
3. **崩溃恢复与复制持久性：** 无 `fork()` 快照、AOF 重写、**`PSYNC2` / `DFLY FLOW`**（Redis 部分重同步协议与 Dragonfly 并行多流全量同步协议）与**原子槽迁移（ASM）**（在不断写的情况下于集群节点间迁移哈希槽）依赖进程内状态机与确定性变更编码，缺陷往往只在 `SIGKILL`、`SIGSTOP` 脑裂或 `DEBUG DIGEST` 校验下暴露。
4. **静默性能回退：** 在百万级 `ops/s` 下，热路径上一次意外堆分配或锁争用就能吞掉 5–10% 吞吐，而所有功能断言依然全绿。

没有任何单一测试套件能覆盖全部四类故障。Rudis 将 **5 层互补验证金字塔** 与主动混沌注入叠加在一起。

---

### 2. 5 层验证金字塔

看表前先用一句话交代四个高频测试术语：
- **Miri：** Rust 官方解释器，专门检测 `unsafe` 代码中的未定义行为（如非法内存别名）。
- **TCL 测试套件：** Redis/Valkey 官方用 Tcl 脚本编写的集成测试集，是衡量协议兼容性的行业金标准。
- **Fuzzing（模糊测试）：** 向解析器持续灌入成千上万条随机或畸形报文，主动挖出崩溃、panic 与 OOM 漏洞。
- **Chaos Soak（混沌长稳压测）：** 连续数小时在负载下注入故障，专门暴露慢速内存泄漏与偶发竞态。

| 层级 | 运行内容 | 实际捕获的深层缺陷 |
|---|---|---|
| **1. Rust 单元测试、双驱动 E2E 与 Miri** | 811 项单元测试 + `io_uring`/`epoll` 双驱动 E2E + `compact.rs`/`smallhash.rs` Miri 校验 | `unsafe` 紧凑布局 UB/别名问题、`io_uring` 与 `epoll` 取消语义差异 |
| **2. 89 套未修改官方 Redis/Valkey TCL 套件** | 全数据结构、Lua、Functions、**ACL**（按用户的命令/Key 权限控制）、淘汰、`WAITAOF`、RDB/AOF、`PSYNC2`、Cluster 切换、ASM | `unit/lazyfree` 暴露的 3.50 MiB/条 `slowlog` 泄漏、`SELECTDB` 渗入 ASM 流、1 ms 超时取整偏移 |
| **3. 7 大主流 SDK 兼容矩阵** | `redis-py 8.1`、`go-redis v9.23`、`ioredis 5.6`、`node-redis 5.5`、`valkey-glide 1.3`、`jedis 5.2`、`lettuce 6.5` × 13 场景 | `redis-py 8` RESP3 `%N` Sentinel 发现映射不兼容、`slave_for` `READONLY` 语义 |
| **4. 协议 Fuzzing 与 24/7 集群 Soak** | `test_fuzz_parsers`（`RESP`、`RESTORE`、RDB/AOF、JSONPath、`FT.*`、集群总线）+ 6 节点 Soak（`soak_cluster.py`）+ 1M+2R HA Soak（`soak_ha.py`） | `KNN 2^63` OOM 预分配漏洞、故障切换竞态、`DEBUG DIGEST` 一致性与 MB/h 内存泄漏监测 |
| **5. 自动化 `memtier` / CPU A/B 门禁** | `scripts/check_perf_regression.py`（与 `origin/main` 交替 A/B，`--cpu` 模式测 `user + sys`） | 热路径意外堆分配、锁争用、`Vec` 扩容回退（可稳定识别 **2–3%** 回退） |

两条铁律保证金字塔绝不自欺欺人：
- **`scripts/tcl_skips/` 纪律：** 每一条跳过的上游 TCL 测试都必须写在 `scripts/tcl_skips/`（版本化的架构差异跳过清单）中，并紧挨着注明**架构原因**（例如 Rudis 无 `fork()`，无法杀 `BGSAVE` 子进程）；已支持功能的失败测试绝不允许跳过。
- **CPU 时间 A/B 与显式 `INCONCLUSIVE` 裁决：** 共享开发机上原始吞吐波动可达 10–40% CV（变异系数）。通过 **6–24 轮交替执行**（A→B、B→A）对比服务端 CPU 耗时（`user + sys`）与 **5% 回退红线**，可清晰分辨 2–3% 真实回退；若宿主机噪声过大则直接判 `INCONCLUSIVE`，绝不蒙混放行。

---

### 3. 主动故障注入：8 场景实时集群混沌工程套件（`scripts/chaos_cluster.py`）

通过兼容性套件只能证明功能正确，不能证明在强杀与广域网抖动下不丢数据。`scripts/chaos_cluster.py`（实时集群故障注入测试引擎）针对 Release 二进制（`target/release/rudis`）拉起 3M+3R 集群，维护严格的 `SET` + `WAIT 1` 确认账本，并在每次故障恢复后断言三条硬不变量：
- 全部 **16,384 个槽**零空洞、零重叠（`cluster_state:ok`）；
- **100% 的 `WAIT 1` 已确认写入**可读且值精确一致（**0 丢失、0 损坏**）；
- 全部节点日志**零 panic / `FATAL` / `SIGSEGV`**。

| # | 场景 | 注入故障 | 实测结果 | 恢复耗时 (s) | 丢写数 |
|---|---|---|---|---:|---:|
| **1** | 主节点 `SIGKILL` 切换 | `kill -9` Master 0（450 条确认写） | Replica 3 升主 | **3.65–3.95** | 0 |
| **2** | 脑裂冻结与解冻 | `SIGSTOP` Master 1 持续 8 s → `SIGCONT`（600 条确认写） | Replica 4 升主；旧主降级为 `slave` | — | 0 |
| **3** | 在线 ASM 槽迁移 | 并发写入下迁移槽 10923–12922（750 条确认写） | 2,000 槽在线迁移完成 | **0.38–0.42** | 0 |
| **3b** | ASM 迁入中途强杀目标主 | `SIGKILL` 迁入目标 Master 2（4,000 key 在途） | Replica 5 升主；16,384 槽完整 | — | 0 |
| **4** | Maxmemory 淘汰风暴 | 16 MiB `allkeys-lru` 节点灌入 6,000 × 4 KiB | 内存受控（淘汰 2,508 条）；`AUTOTUNE` 告警触发 | — | 0 |
| **5** | 非对称断连部分重同步 | `SIGSTOP` + `CLIENT KILL replica`（100 条间隙写） | `PSYNC2 +CONTINUE` 部分追平（`sync_full` 不变） | **0.25–0.41** | 0 |
| **6** | 慢副本灰故障保护 | 主内存 `>= 85%` 下健康副本 + 卡死 TCP 副本 | 仅踢慢副本；健康副本零影响 | **0.20–0.40** | 0 |
| **7** | 高 RTT 抖动 WAN 代理 | 免 root `LatencyProxy`（80 ms ± 40 ms）+ 断流（80 key） | 经 `PSYNC2 +CONTINUE` 收敛 | **0.41** | 0 |

整套 8 场景套件仅需 **36 s** 且无需 root 权限，每晚在 `.github/workflows/extended.yml`（`cluster_chaos`）自动运行。

---

### 4. 上游生产 Bug 挖掘与 CI 暴露的深层可靠性教训

持续审计 Valkey 与 Dragonfly 的最新生产修复与 CVE，结合自有 CI，帮我们在用户踩坑前拦住了四个深层架构隐患：

1. **级联复制换主漏重同步（`DFLY FLOW`，源自 Dragonfly #7913）：** `PSYNC2` 路径调用了 `attach_to_new_master()` 与 `finish_full_resync()`，但并行 `DFLY FLOW` 路径遗漏了两处调用，导致 `M1 → R1 → R2` 拓扑下 `R1` 切到 `M2` 时下游子副本残留脏数据。已在两个 `DFLY FLOW` 分支补齐并增加 `test_cascading_replication_upstream_switch_e2e`。
2. **损坏 Stream PEL 校验（源自 Valkey #4073）：** Stream 的 **PEL**（Pending Entries List，待确认消息表）记录已投递给消费者但尚未 ACK 的消息。审计发现 Rudis 已免疫 `CVE-2026-25243`（得益于 `src/redis_rdb.rs`——Rudis 的 RDB 二进制快照加载器——的 Rust 切片边界检查）且已拒绝跨消费者共享 NACK，但在同一消费者 PEL 内会静默覆盖重复 ID。现已改为严格拒绝并补齐单元测试。
3. **节点内热槽均衡 `INCR` 竞态：** 将热槽从 Shard 1 迁往 Shard 0 时，单键 `INCR` 可能落在 `DrainSlotKeys` 与 `SetSlotOwner` 的间隙命中空表，把计数器从 `1,973` 重置为 `1`。通过微秒级跨分片客户端暂停屏障（`set_client_pause` + `sync_slot_tables` + RAII 恢复）根治。
4. **`cross-shard-strict` 流水线快路径绕过：** 多命令 pipeline 在 `src/connection/client_loop.rs`（单连接 TCP 读写循环）走聚合批处理路径时未检查 `cross_shard_strict()`，导致严格模式跨分片操作绕过屏障。补上一条 relaxed 原子检查即可零开销封堵。

---

### 5. 晋级流水线、85→16 min 本地 CI 与 86.8→6.53 min 多架构发版

| 流水线 | 优化前 (min) | 优化后 (min) | 提升 |
|---|---:|---:|---|
| 本地全量 CI（`scripts/ci_local.sh`） | 85 | **16–20** | **4.3×–5.3× 提速** |
| 多架构发版（`.github/workflows/release.yml`） | 86.8 | **6.53** | **13.3× 提速** |

开发者从不直接推送 `origin/main`，每次提交都经过自动化多级门禁（`scripts/ci_local.sh` 负责本地预推与并行测试，`scripts/ci_nightly.sh` 负责夜间晋级，`scripts/soak_continuous.sh` 负责 24/7 集群长稳压测）：

```text
  开发者提交
         │
         ▼
  1. 本地预推门禁：scripts/ci_local.sh --pre-push
     逐提交校验：cargo fmt、clippy（双特性集）、811 单元测试（约 1 min/提交）
         │
         ▼
  git push origin staging
         ├──────────────────────────────────────────┐
         ▼                                          ▼
  2a. 夜间定时任务（scripts/ci_nightly.sh）    2b. GitHub Actions CI（.github/workflows/ci.yml）
      • 单次构建 → Linux net/PID 命名空间            （须在同一 SHA 上全绿）
        5 路并行（16–20 min）：
        [release io_uring] [coverage epoll]
        [tcl-core] [tcl-repl] [tcl-persist-cluster]
      • 交替 CPU A/B 门禁（--perf-ab）
         └──────────────────┬───────────────────────┘
                            ▼
  3. 快进晋级：git push origin <sha>:main
                            │
                            ▼
  4. 24/7 连续 6 节点集群 Soak（scripts/soak_continuous.sh）
     独立物理核连续跑 6 小时分段压测
```

#### 将本地全量 CI 从 85 min 压到 16–20 min（`scripts/ci_local.sh`）
- **`flock` 独立 worktree 单次构建 + 5 路扇出：** 在 `target/ci-worktree` 一次性编译 Release 二进制、Release E2E（按耗时从长到短调度）与 `cargo-llvm-cov` 覆盖率构建，再并行扇出 **5 条测试泳道**。
- **Linux 网络 + PID 命名空间与物理核隔离：** Linux **命名空间**（`unshare`）可免 root 为每条并行泳道分配独立的 `localhost` 端口与进程树。`netns()`（`unshare -rn`）为并行 Rust E2E 隔离回环端口且保持宿主机 PID 唯一；`tcl_netns()`（`unshare -rnpf --mount-proc`）为每条 TCL 泳道分配独立网络与 PID 命名空间，退出时由内核自动回收孤儿进程，彻底消除端口冲突。
- **变更感知裁剪：** 纯文档提交跳过重型泳道；仅当 `src/` 变动时触发 `--perf-ab`（可用 `CI_FULL=1` 强制全量）。

#### 将多架构发版从 86.8 min 压到 6.53 min（`.github/workflows/release.yml`）
**QEMU 用户态模拟**是在 `x86_64` CPU 上用软件逐条翻译执行 `ARM64` 指令，编译 `linux/arm64` Rust 二进制比原生慢一个数量级，早期耗时高达 **86.8 min**（1 小时 26 分 49 秒）。切换为 **原生 GitHub Runner**（`ubuntu-22.04` 编 `x86_64`、原生 ARM64 机器 `ubuntu-24.04-arm` 编 `ARM64`）后，全流程缩短至 **6.53 min**（6 分 32 秒）：

1. **`build`（并行，约 4.33 min）：** 原生 **Fat-LTO**（跨全量 crate 的全局链接时优化）编译双架构并打包 `.tar.gz` 与 `.sha256`。
2. **`docker-build` + `docker-merge`（缓存约 0.75 min）与 `helm`（0.18 min）：** 原生构建并合并 `ghcr.io` 多架构 **OCI**（Open Container Initiative 容器与制品开放标准）镜像清单，推送 OCI Helm Chart。
3. **`smoke-e2e`（1.05 min）：** 直接拉取刚发布的镜像，校验非 root UID `1000`、`SET`/`GET` 与 `/healthz`/`/readyz`/`/metrics`，再拉起真实 **`kind`**（Kubernetes IN Docker，轻量级本地 K8s 测试集群）集群，执行 **3-Pod `mode=ha`** `helm install` 并强删主 Pod（`kubectl delete pod rudis-ha-0 --grace-period=0 --force`），断言自动选主且 **0 条 `WAIT 1` 写入丢失**。

---

### 6. 局限与复现方式

- **广域网混沌边界：** 场景 7 的 `LatencyProxy` 免 root 覆盖了真实 TCP RTT/抖动与中途断流；内核级乱序与 ECN 仍需特权宿主机上的 `tc netem`。
- **24/7 Soak 核隔离：** 连续 Soak 需要独立预留一组物理核，避免后台流量污染本地 `--perf-ab` 基准。

```bash
## 1. 本地预推门禁（fmt、clippy、811 单元测试、编译全部测试目标）
bash scripts/ci_local.sh --pre-push origin/main HEAD

## 2. 完整 8 场景实时集群混沌套件（约 36 s，免 root）
cargo build --release --bin rudis
python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis

## 3. 协议解析器对抗 Fuzzing
bash scripts/run_fuzz_tests.sh
```

---

*上一篇：[第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验](11-cloud-native-s3-k8s-operator-and-dx.md) | 下一篇：[第 13 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](13-contributing-guide-and-codebase-map.md) | [系列目录](README.md)*

---

## 第 13 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 13 篇（终章）。*

前 12 篇讲的是 Rudis **为什么**这样设计——从 thread-per-core `io_uring` 引擎、40 字节条目与紧凑集合结构，到无 `fork()` 快照、在线集群扩缩容、NVMe/S3 分层、原生 Kafka 网关、自动驾驶式 `AUTOTUNE`、Kubernetes Operator 以及 5 层验证金字塔。这最后一篇面向真正动手写代码的你。

无论你是想修一个隐蔽 Bug、补一条缺失的 Redis 或 Kafka 命令，还是想从热路径里再抠出几十纳秒，直接空降一个体量不小的系统级 Rust 仓库往往无从下手。这篇终章给出完整的心智模型、单条命令全链路追踪、最新模块地图、6 步接入清单以及 5 条工程红线，帮你干净利落地合入第一个 PR。

---

### 1. 代码导览：一条命令的完整生命周期

熟悉 Rudis 代码库最快的方法，是跟着一条请求走完它从 TCP 字节流进入网卡、改表落盘，再把响应写回客户端的全过程。

假设客户端发来一条单 key 写命令 `SET foo bar`，或者一条 pipeline 批处理里的 `MGET k1 k2`（其中 `k1` 落在 Shard 0，`k2` 落在 Shard 3）。这些字节在 `src/` 里的完整流转路径如下：

```text
  客户端 TCP Socket (io_uring / epoll)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. 连接读写循环  —  src/connection/client_loop.rs                    │
  │    将原始网络字节读入当前连接的 Monoio 缓冲区                         │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 2. 零拷贝解析器  —  src/resp.rs 与 src/resp/                         │
  │    将 RESP2 / RESP3 / Memcached 帧解析为 enum Command                │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Pipeline 聚合器（Squasher） —  src/connection/squash.rs           │
  │    把连续 pipeline 命令按目标 shard 折叠成 `remote_batches`           │
  │    （遇到阻塞或状态变更类特殊命令时先刷出当前批次）                    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. 分片路由与跨核 Mesh  —  src/router.rs                             │
  │    计算 key 哈希（`target_shard_and_hash`）→ 本地快路径 或           │
  │    无锁跨分片 Mesh（`execute_remote*`、`XShardWriteGuard`）          │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. 分片 Actor 与存储引擎  —  src/shard.rs → src/table.rs (& table/)  │
  │    `ShardDb` 在绑定核心上处理 `ShardMessage`                         │
  │    独占访问 `RudisTable` / `RudisFlatTable`（零互斥锁！）             │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. 持久化与复制                │  │ 6b. 紧凑响应返回                │
  │     src/aof/encode.rs          │  │     64 字节 `CompactResp`       │
  │     src/aof.rs, replication.rs │  │     （<=30 B 零堆内联）         │
  │     确定性重编码               │  └─────────────────────────────────┘
  │     （`command_to_resp`）      │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 编码与批量回写   │
                                      │    src/connection/resp_write.rs │
                                      │    单次 `io_uring` 批量写回     │
                                      └─────────────────────────────────┘
```

1. **网络读取（`src/connection/client_loop.rs`，单连接 TCP 读写循环）：** 每条 TCP 连接归属单个绑核分片线程上的 Monoio（`io_uring`）异步任务，零跨线程锁。
2. **零拷贝解析（`src/resp.rs`、`src/resp/`）：** 将 **RESP2/RESP3**（Redis TCP 线协议第 2/3 版；RESP3 原生支持 Map、Set、浮点数与带类型 Null）或 Memcached 帧直接解析为 `enum Command`，基于读缓冲切片 `Bytes`。
3. **Pipeline 聚合（`src/connection/squash.rs`）：** 当客户端使用 **Pipeline**（在单条连接上连续发送多条命令而不逐条等待响应）时，聚合器会检查屏障命令（`is_special_pipeline_cmd`，如 `MULTI`/`EXEC`、`BLPOP`、`SUBSCRIBE`、`SELECT`、`WAIT`），将其余普通命令按目标分片折叠为 `remote_batches`。
4. **分片路由（`src/router.rs`——Rudis 的 `Router` 与跨核 Mesh，配合 `src/connection/cmd_meta.rs`）：** 提取 key、计算哈希与归属分片（`target_shard_and_hash`），本地直接执行或通过无锁跨核 Mesh（`execute_remote*`）配合 `XShardWriteGuard`（基于条纹 **Seqlock**——一种让读者无需加互斥锁即可检测并发写并重试的无锁序列号计数器——的跨分片写屏障）协调执行。
5. **分片执行与存储（`src/shard.rs` → `src/table.rs`、`src/table/`）：** 每个核心的 `ShardDb`（独占一份 key 分区的单核分片 Actor）独占自己的 `RudisFlatTable`（Rudis 的扁平 DashTable 哈希表），无 `Mutex`、无 `RwLock`、无伪共享。
6. **确定性 AOF 与复制（`src/aof/encode.rs`、`src/aof.rs`、`src/replication.rs`）：** 每条写命令经由 `command_to_resp`（确定性线协议重编码器）重编码后再写入 **AOF**（Append-Only File 持久化日志）并发送给副本。
7. **紧凑响应与批量回写（`CompactResp` → `src/connection/resp_write.rs`）：** 30 字节以内响应直接内联在 64 字节 `CompactResp`（固定尺寸内联响应信封）中零分配返回，再经单次 `io_uring` 批量刷回客户端。

---

### 2. 模块地图：速查 `src/` 与 `deploy/`

| 模块路径 | 核心职责 | 常见 PR 类型 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 参数解析、分片绑核、`io_uring`/epoll 启动、定时心跳、`SIGHUP` TLS 热重载 | 新增启动参数或后台维护任务 |
| `src/autoconfig.rs`、`src/autotune.rs`、`src/timeseries.rs` | 硬件自动配置（SMT/NUMA/IRQ/cgroup）、闭环 `AUTOTUNE`、`TS.*` 自监控、三大灰故障保护 | 拓扑探测、调优策略、告警规则 |
| `src/config.rs`、`src/connection/config.rs` | `rudis.conf` 解析、`CONFIG GET/SET/REWRITE`、`CONFIG_SET_DIRECTIVES` | 新增或修复配置项 |
| `src/resp.rs`、`src/resp/` | 零拷贝 RESP2/RESP3/Memcached 解析器（`spec.rs`、`parse/`）与 `enum Command` | 新增命令变体或选项解析 |
| `src/command_info.rs`、`src/command_docs.rs`、`src/connection/cmd_meta.rs` | `COMMAND`/`INFO`/`DOCS` 元数据、key 提取（`cmd_single_key`、`for_each_cmd_key`） | 注册命令元数据与 key 规格 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | 连接读写循环、pipeline 聚合（`remote_batches`）、RESP2/RESP3 响应编码 | 批处理快路径、RESP3 协议格式 |
| `src/router.rs`、`src/block.rs` | key 哈希、跨分片 Mesh（`execute_remote*`）、1,024 条带 Seqlock、零轮询 `BlockHub`（`BLPOP` 等阻塞命令的等待注册表） | 多键编排或阻塞唤醒 |
| `src/shard.rs` | 单分片 Actor 循环（`ShardDb`、`ShardMessage`）、64 字节 `CompactResp`、命令分发 | 将 `Command` 接入分片执行 |
| `src/table.rs`、`src/table/`、`src/compact.rs`、`src/smallhash.rs`、`src/packed*.rs`、`src/zindex.rs` | `RudisFlatTable`（DashTable）、`CompactKey`（24 B）、`CompactStr`（16 B）、紧凑集合（`SmallHash`、`PackedHash`、`PackedList`、`PackedSet`、`PackedZSet`、`ZIndex`） | 数据结构命令、TTL、内存布局 |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | **RDB** v11 二进制快照读写、流式增量 RDB 解析、AOF 持久化、确定性 `command_to_resp` | 新增写命令或 RDB/AOF 改动 |
| `src/replication.rs` | `PSYNC2`、并行 `DFLY FLOW` 全量同步、双通道复制、`RdbSpool`（`memfd_create`）、`WAIT`/`WAITAOF` | 复制协议与故障切换同步 |
| `src/cluster.rs`、`src/asm.rs` | Gossip、`CLUSTER *`、`MOVED`/`ASK`、原子槽迁移（`CLUSTER MIGRATION`）、内建 Sentinel HA | 集群命令与高可用 |
| `src/pubsub.rs`、`src/kafka/mod.rs`、`src/kafka/protocol.rs` | 分段位图 Pub/Sub 与 `SPUBLISH`、原生 Kafka 二进制网关（`--kafka-port 9092`）、RecordBatch v2 + CRC32C、Consumer Group | 消息路由、Kafka API、Stream 互通 |
| `src/tiering.rs`、`src/s3.rs` | 每分片 `O_DIRECT` NVMe 分层（`ShardTierManager`）、Stream/Kafka 分块卸载、零依赖 AWS SigV4 S3 客户端（4-Worker 池、RDB 恢复/备份、冷分块归档） | 分层存储、S3 对象存储 |
| `src/search.rs`、`src/vector.rs`、`src/scripting.rs`、`src/acl.rs`、`src/telemetry.rs` | 原生 `FT.*` / **HNSW**（图向量索引）/ **PQ**（乘积量化）/ `SEMANTIC.*`、Lua 5.4 VM 与 **VLL**（超轻量锁）、**ACL**（按用户权限控制）、`/metrics` 与 `/healthz`/`/readyz` | 检索、向量 AI、Lua、安全与可观测 |
| `src/doctor.rs` | `rudis doctor`（主机/在线体检）与自动脱敏 `rudis support-bundle`（诊断包导出） | 排障诊断与开发者体验 |
| `deploy/k8s/operator/` | Go Kubernetes Operator（`rudis.io/v1alpha1`、`kind: Rudis` **CRD**），支持最高偏移量 `REPLICAOF` 切换与 `io_uring` seccomp | K8s CRD、Reconciler 与 **RBAC**（角色权限） |

---

### 3. 实战清单：端到端新增一条 Redis 命令

每一条新命令都会依次经过同样的 **6 个检查点**：

1. **线协议解析（`src/resp.rs` 与 `src/resp/`）：** 在 `enum Command` 新增变体并接入 `parse_command` / `build_command`。入口即校验参数数量与类型，严格对齐 Redis 原生错误前缀（`ERR wrong number of arguments for '<cmd>' command`、`ERR value is not an integer or out of range`），官方 **TCL 测试套件**（Redis/Valkey 官方 Tcl 集成兼容测试）与多个 SDK 会逐字断言错误前缀。
2. **注册元数据、Key 规格与 ACL（`src/connection/cmd_meta.rs`、`src/command_info.rs`、`src/acl_categories.rs`）：** 在 `cmd_single_key` / `cmd_primary_key` / `for_each_cmd_key` 中补齐变体，驱动分片路由与按 key **ACL**（访问控制列表）鉴权。`command_info.rs` 会动态探测 `crate::resp::build_command`，标准上游命令接入解析器后会自动出现在 `COMMAND`、`COMMAND INFO`、`COMMAND DOCS` 与 ACL 分类中——只需核对标志位（`readonly`、`write`、`fast`、`noscript`）。
3. **路由与执行（`src/connection/`、`src/router.rs`、`src/shard.rs`、`src/table.rs`）：**
   - *单 key 命令：* 经 `target_shard_and_hash(key)` 路由，在 `ShardDb` 分发并在 `RudisTable` / `src/table/<type>.rs` 实现，同时核对 `squash.rs` 的 `is_special_pipeline_cmd`。
   - *无 key 管理/集群命令：* 直接在 `src/connection/command.rs` / `local_command.rs` 或 `src/cluster.rs` 处理。
   - *多 key 命令：* 遵守 `cross-shard-strict`（见 `docs/differences.md`），通过 `execute_remote_many` 或 `squash.rs` 按分片合批。
4. **确定性 AOF 与复制编码（`src/aof/encode.rs`）：** **Rudis 没有通用的 AOF/复制兜底序列化器。** 每条写命令必须在 `command_to_resp` 中显式编码其确定性状态效果（例如相对过期 `EX 10` 转为绝对 `PEXPIREAT <ms>`，随机 `SPOP` 转为 `SREM`）。
5. **区分 RESP2 与 RESP3（`src/connection/resp_write.rs`）：** 返回 Map（`%N`）、Set（`~N`）、Double（`,`）或 Null（`_\r\n` vs. `$-1\r\n`）时务必检查 `CURRENT_CLIENT_RESP3`。
6. **分层补齐测试：** 在对应模块 `tests.rs` 加单元测试，在 `tests/e2e_*.rs` 加 TCP 端到端测试，并对 Release 构建跑对应的官方 Redis TCL 套件。

---

### 4. Reviewer 严格把关的 5 条工程红线

1. **绝不阻塞 Monoio 分片事件循环。** 每个分片线程在单个 `io_uring`/epoll 循环上复用成百上千条连接。在分片任务里调用 `std::thread::sleep`、阻塞 `std::net` 或同步磁盘 I/O 会直接卡死该核所有客户端。一律使用 `monoio::time::sleep` 与异步 I/O（或像 `src/s3.rs` 一样交给独立后台线程池）。
2. **每处 `unsafe` 必须附带 `// SAFETY:` 证明。** 整个 crate 开启了 `#![deny(clippy::undocumented_unsafe_blocks)]`。改动 `src/compact.rs` 或 `src/smallhash.rs` 时必须跑通 `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh`（**Miri** 是专门检测 `unsafe` Rust 未定义行为的解释器）。
3. **守住编译期结构体尺寸红线。** `RudisEntry == 40 B`、`RudisValue == 16 B`、`CompactKey == 24 B`、`CompactResp == 64 B`（核心内存键值与响应结构体）均有编译期断言保护。`RudisEntry` 多 8 字节在 1,000 万 key 下就是 **+80 MB** 内存；`CompactResp` 超过 64 字节会让每次跨分片响应多跨一条 **CPU Cache Line**（CPU 每次从内存加载到 L1/L2 缓存的 64 字节最小单位）。
4. **绝不用 `scripts/tcl_skips/` 遮盖真实 Bug。** `scripts/tcl_skips/`（架构差异 TCL 跳过清单）中的条目仅限有明确注释说明的架构差异（如无 `fork()`）。
5. **每次提交只做一件事，遵循 Conventional Commits。** 使用 **Conventional Commits**（如 `feat:`、`fix:`、`perf:` 前缀）配合 `scripts/ci_local.sh --pre-push` 逐提交校验，保持 `git bisect` 快速干净。

---

### 5. 本地开发与验证循环

从最快的反馈循环由内向外推进：

```bash
## 1. 极速内循环（约 10 s：格式、clippy、811 项单元测试）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

## 2. 定向 TCP 端到端测试
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

## 3. 针对 Release 构建跑单套官方 Redis TCL 套件
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

## 4. 提交 PR 前跑与门禁完全一致的预推检查
bash scripts/ci_local.sh --pre-push origin/main HEAD

## 5. 若改动 deploy/k8s/operator/，运行 Go 单元测试
(cd deploy/k8s/operator && go test ./...)
```

> **提示：** 单个 `e2e_*` 测试二进制内部绑定固定本地端口，因此直接 `cargo test` 时需加 `--test-threads=1`。使用 `scripts/ci_local.sh` 时，每个二进制都会被包在独立 **Linux 网络命名空间**（`unshare -rn`，为每个进程提供隔离的 `localhost` 端口空间）中安全并行。

准备好认领第一个 Issue 了吗？欢迎逛逛 GitHub 上的 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 与 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted)——提交 PR 后自动化预审与 CI 会立即帮你完成验证。

---

*上一篇：[第 12 篇：测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md) | [系列目录](README.md)*
