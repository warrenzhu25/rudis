> **语言：** [English](../README.md) | **中文**

# Rudis 内部原理 — 工程技术博客系列

Rudis 在 [`docs/internal/`](../../internal/) 下有 21 篇源码级规格文档（约 1.3 MB），适合改具体模块时查阅。这个 **16 篇单主题系列（总纲 + 15 篇专题）** 面向通用软件工程师，从背景概念扫盲出发，每篇深挖一个核心子系统，统一遵循 **「背景与概念扫盲 → 行业痛点与竞品对比 → Rudis 架构设计与演进 → 深度工程教训 → 独立 Benchmark 对比表与复现」** 的清晰结构，所有数字均来自仓库内可复现的基准测试与真实 commit。

- **Kindle / 电子书版本（内嵌等宽英文字体 + 中文字体，解决中英混排错位）：**
  - [中文 EPUB（`rudis-blog-zh-CN.epub`）](../rudis-blog-zh-CN.epub)
  - [English EPUB（`rudis-blog-en.epub`）](../rudis-blog-en.epub)
- **发布长文（Show HN 配套）：** [像欠债一样测试一个 Redis 兼容数据库](testing-a-database.md)

---

## 系列目录

- **🌟 第 0 篇（总纲，推荐先读）：[为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库：Rudis 的初心、架构权衡与实测](00-why-we-built-rudis.md)**
1. **[第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md)**
   如何无全局锁跑满多核、pipeline squashing 与无锁跨 shard `MGET`/`MSET`、16 核实测对比 Dragonfly v2.1 & Valkey 9.2，以及为什么最初给跨 shard `MSET` 加锁把吞吐打崩了 98%。
2. **[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md)**
   无 stop-the-world 扩容的可扩展哈希、`CompactKey` (24 B) + `CompactStr` (16 B) 极致布局、jemalloc 档位对齐、10M×32 B 94.1 B/key 与 1M×1 KiB 1.14 KiB/key（比 Valkey 9.2 省 15%），以及 `unit/lazyfree` 30% 偶发失败如何牵出 3.5 MiB/条的 `slowlog` 泄漏。
3. **[第 3 篇：集合数据结构、位压缩小字符串与原生扩展](03-collection-data-structures-and-memory-packing.md)**
   `CompactStr` 多字母表位压缩（64 B hex 达 102.5 B/key，领先 Valkey 9.2 14.2 B/key）、`SmallHash`/`PackedHash`（零分配 `HGETALL` 与 `HEXPIRE`）、`PackedList`（较 Dragonfly v2.1 省 7.0%）、`PackedSet`、`PackedZSet`（直降 −28.5%）与单拷贝 `ZIndex`，以及原生 Rust JSON 与 Bloom/Cuckoo/CMS/Top-K 概率数据结构。
4. **[第 4 篇：无 `fork()` 持久化、双通道复制与零停机迁移](04-persistence-replication-and-zero-downtime-migration.md)**
   无 `fork()` 一致性 RDB 快照、并行 shard 全量同步（3.05 s → 0.97 s，594 MB/s）、`memfd_create` 反杀纯内存 `Vec<u8>` 无盘加载（提速 35%）、AOF 14.2× 冷启动回放，以及 Shard-to-Shard 直连 `DFLY FLOW` 零停机 Valkey 迁移（659 MB/s，1.06× Dragonfly v2.1）。
5. **[第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容](05-cluster-ha-and-live-autoscaling.md)**
   零 Sentinel 1M+2R 高可用（`cluster-replica-votes yes` + Sentinel 发现 API + `/readyz/master`）、3.42 s 平均写就绪 RTO 与 0 丢写、步进式 CoW `CLUSTER MIGRATION`，以及三方在线集群扩缩容（Scale-Out **0.237 s** / Scale-In **0.225 s**，3.66× Dragonfly v2.1 / 107× Valkey 9.2；4T 节点达 **0.166 s / 0.159 s**）。
6. **[第 6 篇：驯服数据倾斜、1.19M tx/s 分片事务与每核无锁 Lua 沙箱](06-taming-skew-transactions-and-lua-sandbox.md)**
   两层自动 Hot-Slot 多核打散（**371K ops/s**，+4.82×）、Per-Shard 强一致单热 Key 阴影缓存（**4.17M ops/s**，4.58× Dragonfly v2.1）、1,024 键级条纹 Seqlock 优化 80/20 混合 `MGET`/`MSET`（**377K ops/s**，+7.40×）、流水线折叠跨分片 `MULTI/EXEC`（**696K–1.19M tx/s**，3.22×–4.61× Dragonfly v2.1）、无护航 VLL 跨分片原子 Lua（**89.0K ops/s**，+7.00×）与跨分片流水线 `MSET` 撕裂读 Bug 复盘。
7. **[第 7 篇：超越内存 — Per-Shard NVMe 分层存储与 AI KV-Cache 卸载](07-nvme-tiering-and-ai-kv-cache.md)**
   每 shard `io_uring` `O_DIRECT` NVMe 分层存储（NVMe 分层 KV 对比 Dragonfly v2.1 领先 **1.63×–2.83×**）、不可变分块冷存储，以及 1–4 MiB vLLM / LMCache KV-Cache 大块零拷贝共享（4 MiB `SET` **5.26 GB/s**）。
8. **[第 8 篇：全文检索、HNSW 向量图、向量量化与 `perf` 性能攻坚](08-search-and-hnsw-vector-engine.md)**
   原生 Rust `FT.*` 全文 BM25 检索（**18.5K QPS**，`perf` 优化 +8.86×，超越 Dragonfly）、多 shard HNSW 向量图（KNN 提速 **4.1×–5.4×**，99.1% Recall@10，p50 = 0.71 ms）、乘积量化（PQ）与 `SEMANTIC.*` LLM 语义缓存。
9. **[第 9 篇：消息与流处理 — Thread-per-Core Pub/Sub、Streams 与原生 Kafka `9092`（分块 NVMe/S3 分层）](09-pubsub-streams-and-kafka-gateway.md)**
   分段无锁存在位图 Pub/Sub（**9.27M deliv/s**，+248%）与 Durable `PUBLISH`（**645K ops/s**，仅增 20.2 MB ΔRSS）、`io_uring` 协程阻塞 Streams，以及原生 Kafka 二进制协议网关（`--kafka-port 9092`、硬件 SSE4.2 CRC32C、零拷贝 RecordBatch v2、Consumer Group 及与官方 Apache Iggy `v0.10.0` 同口径对比实测）。
10. **[第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈](10-autotune-and-gray-failure-self-healing.md)**
    默认开启硬件 Auto-Configure、`AUTOTUNE` + `TS.*` 自监控时序库 + 零热路径开销 `AUTOTUNE DIAGNOSE`，以及三大零配置云上灰故障保护（慢 Replica 自动保主、单核 CPU Steal 动态避让、慢磁盘 AOF `fsync`/IO PSI 自动降级）。
11. **[第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验](11-cloud-native-s3-k8s-operator-and-dx.md)**
    零依赖 AWS SigV4 S3 备份与冷分块归档（4 并发上传池将 ΔRSS 压降 66.1%）、极简 Go Kubernetes Operator（`deploy/k8s/operator/`）、`rudis doctor` 与 `rudis support-bundle`、Docker Compose 开发全家桶与 Homebrew 安装。
12. **[第 12 篇：测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md)**
    89 套官方 Redis/Valkey TCL 套件、7 大主流 SDK 矩阵（含 `valkey-glide`）、8 场景实时集群混沌工程套件（0 丢 `WAIT 1` 写）、24/7 混沌 Soak、上游 Valkey/Dragonfly 缺陷挖掘，以及 85→16 分钟本地 CI 与 87→6 分钟多架构发版。
13. **[第 13 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](13-contributing-guide-and-codebase-map.md)**
    `src/` 逐模块速查、6 步端到端新增 Redis 命令清单（解析 → ACL → 路由 → AOF/复制 → RESP3 → 测试）、5 条工程红线与本地测试命令，帮助新贡献者快速提交第一个 PR。
14. **[第 14 篇：时间序列引擎揭秘 — Gorilla 压缩、标签倒排索引与 Prometheus/InfluxDB 生态对接](14-time-series-engine-and-tsdb-protocols.md)**
    32 分片锁条带并发写入、纯 Rust Gorilla（Delta-of-Delta + XOR）压缩块（1.36 B/样本、11.8× 压缩）、标签倒排索引（10K 序列 71.8 µs 查询）、流式降采样规则、块级二进制 WAL + S3 归档，以及零依赖 Prometheus Remote Write / InfluxDB Line Protocol / PromQL-lite HTTP 对接。
15. **[第 15 篇：可观测性三合一 — Metrics、Logs 与 Traces 同进程联动与架构取舍](15-unified-observability-metrics-logs-traces.md)**
    对标 OpenObserve / GreptimeDB 的架构权衡（为什么主进程不硬塞 DataFusion）、`hash(trace_id)` 同分片零跨核关联设计，以及零外部依赖对接 OTLP（Metrics/Logs/Traces）、Grafana Prometheus（`rate`/`by`/`=~` + 元数据）、Loki、Tempo 与原生 `correlate` 联动端点。
