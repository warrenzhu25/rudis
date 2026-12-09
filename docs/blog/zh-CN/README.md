> **语言：** [English](../README.md) | **中文**

# Rudis 内部原理 — 工程博客系列

这个系列讲 Rudis **为什么这样设计**：每篇围绕一个子系统，先补背景知识，再讲 Redis/Valkey/Dragonfly 各自怎么做、Rudis 的方案和演进过程、踩过的坑，最后给出可复现的压测数据。共 16 篇：第 0 篇总纲，加 15 篇专题。

想看**代码具体怎么写**，读配套的[源码导读](../../source-guide/README.md)。每篇博客开头都标了对应的源码导读章节；两者的推荐搭配顺序见源码导读里的[阅读路线](../../source-guide/README.md#推荐阅读路线)。名词不熟悉时查[术语表](../../source-guide/glossary.md)。

- **电子书（Kindle 等）**：[中文 EPUB](../rudis-blog-zh-CN.epub) · [English EPUB](../rudis-blog-en.epub)（内嵌等宽字体，中英混排的代码不错位）
- **长文**：[像欠债一样测试一个 Redis 兼容数据库](testing-a-database.md)
- **更细的规格文档**：[`docs/internal/`](../../internal/) 下按模块写的设计规格，改具体模块时查阅。

---

## 怎么读

- **第一次读**：先读第 0 篇总纲，再按 1 → 2 → 3 → 4 → 5 的顺序读主干。这五篇讲清楚了多核模型、内存布局、持久化和集群，是其他各篇的基础。
- **第 6–11、14、15 篇**是相对独立的专题，按兴趣挑着读。
- **想参与开发**：第 13 篇是代码地图和新增命令的完整流程，第 12 篇讲测试体系。
- 文中的性能数字都来自仓库里的基准脚本，测试环境和复现命令写在每篇末尾。不同硬件上结果会有差异。

---

## 目录

**总纲**

- [第 0 篇：为什么用 AI Agent + Rust 从零写一个 Redis 兼容数据库](00-why-we-built-rudis.md)
  动机、整体架构、主要取舍和实测结果的概览。建议最先读。

**主干：多核、存储、持久化、集群**

1. [Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md)
   为什么每个核一个线程、互不共享数据；请求怎样在核之间转发；pipeline 怎样按分片折叠。附一个反面教训：给跨核 `MSET` 加锁曾让吞吐下降 98%。
2. [存储引擎：DashTable 与 40 字节条目](02-storage-engine-and-memory.md)
   哈希表怎样按段扩容、避免整表 rehash 的停顿；一条 KV 怎样压到 40 字节；一次偶发测试失败怎样牵出 `slowlog` 的内存泄漏。
3. [集合数据结构与内存压缩](03-collection-data-structures-and-memory-packing.md)
   小字符串的位压缩；Hash/List/Set/ZSet 的紧凑编码；JSON 与 Bloom/Cuckoo 等概率数据结构。
4. [无 `fork()` 持久化、双通道复制与在线迁移](04-persistence-replication-and-zero-downtime-migration.md)
   不 `fork()` 也能生成一致快照；全量同步按核并行；从 Valkey 在线迁移到 Rudis。
5. [内建高可用、原子槽迁移与在线扩缩容](05-cluster-ha-and-live-autoscaling.md)
   不需要单独部署 Sentinel 的主从切换；槽迁移怎样做到原子；集群在线扩缩容。

**专题**

6. [数据倾斜、分片事务与 Lua 沙箱](06-taming-skew-transactions-and-lua-sandbox.md)
   热点槽和热点 key 怎样分摊到多核；跨分片的 `MULTI/EXEC` 与 Lua 怎样保证原子；一次跨分片撕裂读 bug 的复盘。
7. [NVMe 分层存储与 AI KV-Cache 卸载](07-nvme-tiering-and-ai-kv-cache.md)
   冷数据怎样下沉到 NVMe；给 vLLM/LMCache 存放大块 KV-Cache。
8. [全文检索、HNSW 向量检索与性能调优](08-search-and-hnsw-vector-engine.md)
   `FT.*` 全文检索、多分片 HNSW 向量图与量化，以及用 `perf` 定位瓶颈的过程。
9. [Pub/Sub、Streams 与 Kafka 协议网关](09-pubsub-streams-and-kafka-gateway.md)
   多核 Pub/Sub、阻塞式 Streams，以及直接兼容 Kafka 客户端的 `9092` 端口。
10. [自动配置、`AUTOTUNE` 与灰故障自愈](10-autotune-and-gray-failure-self-healing.md)
    启动时自动探测硬件；运行时自动处理慢副本、CPU steal、慢磁盘三类“没宕机但变慢”的故障。
11. [云原生：S3、Kubernetes Operator 与开发者工具](11-cloud-native-s3-k8s-operator-and-dx.md)
    不依赖 SDK 的 S3 备份与归档、K8s Operator、`rudis doctor` 等工具。
12. [测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md)
    官方 TCL 测试套件、多语言 SDK 矩阵、集群混沌测试，以及 CI 提速。
13. [贡献者地图：代码结构与新增一条命令的完整流程](13-contributing-guide-and-codebase-map.md)
    `src/` 各模块速查；从解析到测试，新增一条命令要改哪六个地方；工程红线。
14. [时间序列引擎：Gorilla 压缩与 Prometheus/InfluxDB 对接](14-time-series-engine-and-tsdb-protocols.md)
    时序数据的压缩、标签索引、降采样与归档，以及兼容 Prometheus、InfluxDB 的写入和查询接口。
15. [可观测性三合一：Metrics、Logs、Traces 同进程关联](15-unified-observability-metrics-logs-traces.md)
    三类数据为什么放在同一进程；按 `trace_id` 共置后关联查询怎样只查一个分片；对接 OTLP、Grafana、Loki、Tempo。
