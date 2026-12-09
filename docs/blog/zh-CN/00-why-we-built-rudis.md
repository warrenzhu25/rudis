> **系列总纲（序章）** | [返回系列目录](README.md) | [GitHub 仓库](https://github.com/warrenzhu25/rudis)

# 为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库：Rudis 的初心、架构权衡与实测

*一篇读懂 Rudis：从我对 Redis / Valkey 的 6 个真实痛点出发，讲清楚为什么用 AI 写底层系统反而应该选 Rust、我们是怎么一步步把多核、无 `fork()`、免 Sentinel、Self-Healing 自愈和混沌工程做出来的、中间做过哪些关键设计权衡，以及哪些场景我们依然不如竞品。*

---

## 一、初心：为什么还要造一个 Redis 替代品？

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

## 二、为什么用 AI Coding Agent 写数据库，选 Rust 反而比 C/C++ 顺手？

很多人听说选 Rust 会下意识觉得“所有权、生命周期太难学、编译器太难伺候”。但实际用 AI Agent 写下来，我发现一个很有意思的反常识结论：

- **用 AI 写 C / C++ 其实非常累**：满屏裸指针、手写长度与边界判断，编译器管得太松；AI 生成的代码往往能编过，但跑着跑着就突然 crash、segment fault、use-after-free，定位这种偶发内存破坏极耗精力。
- **用 AI 写 Rust 反而极其顺手**：Rust 严苛的编译器和所有权模型，对 AI 来说是一道天然的**静态护栏**——只要代码过了编译器，再叠加严苛的自动化测试（89 套官方 TCL + 混沌测试 + Fuzzing），后续极少出现莫名其妙的内存崩溃。

换句话说：**人负责想清楚架构取舍与不变量，Rust 编译器帮 AI 守住内存与并发安全底线，自动化测试套帮 AI 守住语义与性能底线**。Rudis 就是这样一步步迭代出来的。

---

## 三、六个痛点，我们具体怎么解、做了哪些权衡、效果如何？

<p align="center">
  <img src="../../assets/rudis-architecture.png" alt="Rudis Thread-per-Core 架构图" width="100%">
</p>

### 1. 多核利用：Thread-per-Core + `io_uring`，用编译器锁死无锁隔离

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

### 2. 消灭 `fork()` 内存税：无 `fork()` 快照 + 零落盘流式增量 RDB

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

### 3. 可控在线扩缩容 + 免 Sentinel 内建高可用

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

### 4. AI 时代的 Self-Healing：热点自适应、免手动调参与云上灰故障自愈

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

### 5. 严苛测试红线：给 AI 写的代码上“四重保险”

让 AI 写底层数据库，最怕“看起来能跑、上线就炸”。我们靠四层自动化门禁兜底：

1. **89 套未修改的官方 Redis/Valkey TCL 测试套件** + 7 大主流语言 SDK 矩阵（含 `valkey-glide`）；
2. **8 场景实时集群混沌工程套件**（`scripts/chaos_cluster.py`，36 s 零 root 全绿）：主节点 `SIGKILL`（强制杀死）、`SIGSTOP`（暂停进程）冻结 8 s 脑裂降级、ASM 槽迁移中途 `SIGKILL`、非对称断连 `PSYNC2 +CONTINUE`、淘汰风暴、慢 Replica 灰故障保主、80 ms 高 RTT 抖动网络代理——严格验证 **0 丢 `WAIT 1` 确认写、0 脑裂、0 panic**；
3. **持续 6 小时集群 Soak 稳态压测** + RESP / RDB / AOF / Cluster Bus 全路径 Fuzzing（模糊测试，持续喂入随机畸形输入）+ `memtier` A/B 性能回归门禁；
4. **主动挖掘 Valkey / Dragonfly 上游生产 Bug 与 CVE**（例如审计 Dragonfly #7913 时抓出我们自身 `DFLY FLOW` 级联复制漏断下游的真实缺陷并补齐 E2E 回归）。

- **深度阅读**：[第 12 篇：测试金字塔、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md)

---

## 四、5 秒上手与一键复现全部数据

```bash
# 1. 5 秒 Docker 体验
docker run --rm -p 127.0.0.1:6379:6379 -p 127.0.0.1:9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello rudis

# 2. 源码编译并亲自复现基准与混沌测试
git clone https://github.com/warrenzhu25/rudis.git && cd rudis
cargo build --release
python3 scripts/benchmark_multicore_suite.py
python3 scripts/test_valkey_migration.py --rudis-bin target/release/rudis --valkey-bin /path/to/valkey-server
python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis
```

> **坦诚边界**：Rudis 目前仍是 `v0.1.0` 个人项目，暂不建议直接替换核心生产 Redis。如果你对 **AI Agent + Rust 写基础设施**、**多核内存数据库** 或 **Self-Healing 云原生运维** 感兴趣，欢迎翻看完整的 [13 篇内部原理系列目录](README.md)，也欢迎提 Issue 和 PR 一起交流！

---

*[返回系列目录](README.md) · 下一篇：[第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md)*
