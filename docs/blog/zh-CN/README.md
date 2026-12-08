> **语言：** [English](../README.md) | **中文**

# Rudis 内部原理 — 工程技术博客系列

Rudis 在 [`docs/internal/`](../../internal/) 下有 21 篇源码级规格文档（约 1.3 MB），适合改具体模块时查阅，但不太适合从头通读。

这个系列用通俗、直接的工程视角讲清楚：**Rudis 是怎么设计的**、**和 Valkey / Dragonfly 有什么本质区别**、**真实实测性能如何**，以及**我们踩过哪些坑、怎么修掉的**。所有数字均来自仓库内可复现的基准测试与真实 commit。

---

## 系列目录

- **🌟 首篇总纲（推荐从这里读）：[为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库：Rudis 的初心、架构权衡与实测](00-why-we-built-rudis.md)**
- **单页完整合集：[Rudis 内部原理（完整合集版）](how-rudis-works-internally-full.md)**
- **发布长文（Show HN 配套）：[像欠债一样测试一个 Redis 兼容数据库](testing-a-database.md)**
1. **[第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md)**
   如何无全局锁跑满多核、pipeline squashing 与无锁跨 shard `MGET`/`MSET`、16 核实测对比 Dragonfly v2.1 & Valkey 9.2，以及为什么最初给跨 shard `MSET` 加锁把吞吐打崩了 98%。
2. **[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md)**
   无 stop-the-world 扩容的可扩展哈希、`CompactKey` (24 B) + `CompactStr` (16 B) 极致布局、10M×32B 94.1 B/key 与 1M×1KiB 1,142 B/key（比 Valkey 省 15%），以及 `unit/lazyfree` 30% 偶发失败如何牵出 3.5 MiB/条的 `slowlog` 泄漏。
3. **[第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`](03-forkless-persistence-and-3x-full-sync.md)**
   无 `fork()` 一致性 RDB 快照、并行 shard 全量同步（3.05s → 0.97s，594 MB/s）、双通道复制，以及为什么纯内存 `Vec<u8>` 无盘加载反比落盘慢 35%、最终靠 Linux `memfd_create` 翻盘。
4. **[第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移](04-cluster-ha-and-atomic-slot-migration.md)**
   `cluster-replica-votes yes` + 内建 Sentinel 发现 API + `/readyz/master`、3.42s 平均写就绪 RTO 与 0 丢写、步进式 CoW `CLUSTER MIGRATION`，以及真实 SDK 和 `kind` 冒烟抓出来的 RESP3/Docker 生产 Bug。
5. **[第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景](05-nvme-tiering-and-ai-workloads.md)**
   每 shard `io_uring` NVMe 分层、1–4 MiB vLLM / LMCache KV-Cache 大块零拷贝共享（4 MiB SET 5.26 GB/s），以及亚毫秒多 shard HNSW 语义缓存（p50 = 0.71 ms）。
6. **[第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版](06-testing-and-engineering-discipline.md)**
   89 套官方 Redis/Valkey TCL 套件、7 大主流 SDK 矩阵（含 `valkey-glide`）、24/7 混沌 Soak、Fuzzing、`memtier` A/B 门禁，以及实机 `docker run` + `kind` `helm install` 端到端冒烟。
7. **[第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](07-contributing-guide-and-codebase-map.md)**
   `src/` 逐模块速查、6 步端到端新增 Redis 命令清单（解析 → ACL → 路由 → AOF/复制 → RESP3 → 测试）、5 条工程红线与本地测试命令，帮助新贡献者快速提交第一个 PR。
8. **[第 8 篇：用 Linux `perf` 全量体检与压榨每一个子系统](08-profiling-and-optimizing-subsystems.md)**
   全子系统正面实测（RDB 对比 8 进程 Valkey、AOF 14.2× 冷启动回放、Lua/Streams/JSON/概率结构/TLS 1.3），以及三轮 `perf` 实战优化：Pub/Sub +248%（9.27M deliv/s）、HNSW KNN 4.1–5.4×（99.1% Recall@10）、全文 BM25 8.86×（18.5K QPS，对比 Dragonfly +14.1%）与 Lua 沙箱加固。
9. **[第 9 篇：驯服数据倾斜 — Hot Slot、Single Hot Key、跨核原子 Lua 与混合 `MGET`/`MSET`](09-taming-skew-hot-slots-hot-keys-and-cross-shard-atomicity.md)**
   全面攻克真实生产中的倾斜与跨核并发短板：无护航 VLL 跨分片原子 Lua（**89K/s**，+7.00×，高于 Dragonfly）、两层自动 Hot-Slot 多核打散与核间均衡（`HOT-LUA-1K` **371K/s** +4.82×、同核邻居 p99 **−40.5%**）、Per-Shard 强一致单热 Key 阴影缓存（**4.17M/s**，p99 0.455 ms，4.58× Dragonfly）以及 1,024 键级条纹 Seqlock 优化 80/20 混合 `MGET`/`MSET`（**377K/s**，+7.40×，1.56× Dragonfly）。
10. **[第 10 篇：250ms 在线集群扩缩容、1,024 条带 VLL 事务锁，以及一次真实撕裂读 Bug 复盘](10-250ms-live-cluster-autoscaling-and-striped-transactions.md)**
   三方在线集群扩缩容实测（`3M→4M→3M`、HA `3M+3R→4M+4R` 与 16 核 `3M×4T→4M×4T`）：摘除写暂停窗口同步 `fsync()` 后 Scale-Out **0.237 s（102.9 MB/s，3.66× Dragonfly / 106.5× Valkey）**、Scale-In **0.225 s（108.1 MB/s，1.36× Dragonfly / 359.5× Valkey）**、4T 多核达 **0.166 s / 0.159 s（152.7 MB/s）**，事务流水线折叠跨分片 `MULTI/EXEC` 达 **696K–1.19M tx/s（3.22×–4.61× Dragonfly）**，以及发版前拦截跨分片流水线 `MSET` 撕裂读与 ACL 绕过的完整复盘。
11. **[第 11 篇：Search 向量检索引擎、Thread-per-Core Pub/Sub 与自动驾驶式 Auto-Tune](11-search-vector-and-pubsub-internals.md)**
   深度拆解 Rudis 原生 Rust `FT.*` 全文检索 / HNSW / 乘积量化 PQ / `SEMANTIC.*` 语义缓存、分段无锁存在位图 Pub/Sub & Redis 7 `SPUBLISH`，以及默认开启硬件 Auto-Configure + `AUTOTUNE` + `TS.*` 自监控时序库 + 零热路径开销 `AUTOTUNE DIAGNOSE` 与 Redis/Valkey/Dragonfly 的架构差异与取舍。
12. **[第 12 篇：无全局锁 Lua 沙箱、Streams、原生 JSON / 概率数据结构与流式增量 RDB](12-lua-streams-json-and-probabilistic-internals.md)**
   拆解每核独立 Lua VM、无护航 VLL 跨分片原子执行与沙箱加固、`io_uring` 协程阻塞 Streams、原生 Rust JSON 与概率数据结构，以及零落盘流式增量 RDB + Shard-to-Shard 直连 `DFLY FLOW`（真实 Valkey 迁移 658.9 MB/s，对比 Dragonfly 1.06×）。

13. **[第 13 篇：混沌工程、云上灰故障自愈，以及上游生产 Bug 挖掘实战](13-chaos-engineering-gray-failures-and-upstream-bug-mining.md)**
    8 场景实时集群混沌工程套件（36 秒全绿、0 丢 `WAIT 1` 写、高 RTT 抖动网络代理）、三大零配置云上灰故障保护（慢 Replica 自动保主、单核 CPU Steal 动态核避让、慢磁盘/AOF `fsync` 自动降级），以及从 Valkey/Dragonfly 上游 commit 和 CI 中挖出的真实生产缺陷复盘。
14. **[第 14 篇：集合数据结构、位压缩小字符串与极致内存紧缩实战](14-collection-data-structures-and-memory-packing.md)**
    `CompactStr` 多字母表位压缩（30 B 十六进制零堆内联、64 B ASCII 117.9 B/k 打平 Valkey 9.2、64 B hex 102.5 B/k 领先 Valkey 14.2 B/k）、`RawSegment::grow_arena` jemalloc 档位对齐、`SmallHash`/`PackedHash`（零分配 `HGETALL` 与 `HEXPIRE`）、`PackedList`（较 Dragonfly v2.1 省 7.0%）、`PackedSet`、`PackedZSet`（直降 −28.5%）与单拷贝 `ZIndex`、跨分片 `BlockHub` 与 `SORT`，以及全量 ΔPSS 对比与取舍剖析。
15. **[第 15 篇：单引擎统一 Redis + Kafka — `io_uring` 分块 NVMe/S3 分层、零依赖 S3 客户端与极简 K8s Operator](15-unified-redis-kafka-chunked-nvme-s3-tiering.md)**
    原生 Kafka 二进制网关（`--kafka-port 9092`、RecordBatch v2 + CRC32C + LZ4、Consumer Group、`BlockHub` 零轮询唤醒与 Redis Stream / Durable Pub/Sub 互通）、借鉴 Apache Iggy 的不可变分块 NVMe 分层（4 核 **966.6K msgs/s Produce** / **772.9K msgs/s Fetch**，达官方 Apache Iggy `v0.10.0` 的 **82.7%** 且总 RSS 省 **5.1×–8.4×**；NVMe 分层 KV 对比 Dragonfly `v2.1` 领先 **1.63×–2.83×**；Durable `PUBLISH` **645.0K ops/s** 仅增 **20.2 MB ΔRSS**）、零依赖 AWS SigV4 S3 归档、`rudis doctor` / `support-bundle` / Docker 全家桶，以及极简 Rudis K8s Operator。
